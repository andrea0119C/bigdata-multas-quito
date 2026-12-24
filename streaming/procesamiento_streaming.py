"""Consumidor Spark independiente: calidad, alertas, cuarentena y ventanas."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import csv
import json
from pathlib import Path
import time
import os
import statistics

from pyspark.sql import SparkSession, functions as F, types as T
from contrato_streaming import cargar, validar_run_id, motivo_python

def crear_spark():
    return (SparkSession.builder.appName("Multas Quito - Streaming S12")
            .config("spark.sql.session.timeZone", "America/Guayaquil")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.streaming.numRecentProgressUpdates", "200")
            .getOrCreate())

def preparar(root, storage, run_id):
    root=Path(root).resolve(); storage=Path(storage).resolve(); validar_run_id(run_id)
    c, schema_json=cargar(root)
    schema=T.StructType.fromJson(schema_json)
    for campo in c["streaming"]["campos_adicionales"]:
        schema.add(T.StructField(campo["name"],T.StringType(), True)) # nullable al ingerir, validar después
    base=root/"data/streaming"/run_id
    rutas={"inbox":storage/"inbox"/run_id, "manifest":storage/"state/runs"/(run_id+".json"),
           "alertas":base/"alertas.parquet", "cuarentena":base/"cuarentena.parquet",
           "ventanas":base/"ventanas.parquet", "checkpoint":root/"checkpoints"/run_id,
           "evidencias":root/"streaming/evidencias"/run_id}
    # Inbox lo crea el productor o contenedor storage; consumidor no escribe.
    for k in ("checkpoint","evidencias"): rutas[k].mkdir(parents=True,exist_ok=True)
    return rutas,schema,c

def clasificar(df,c,run_id):
    v=F.col("velocidad_kmh"); m=F.col("valor_multa_usd")
    vel=c["velocidad"]; s=c["streaming"]; monto=c["monto"]; regla=s["clasificacion"]
    pares=[]
    for radar in c["catalogo_radares"]:
        pares.extend((F.lit(radar["id_radar"]),F.lit(radar["sector_vial"])))
    sector_esperado=F.element_at(F.create_map(*pares),F.col("id_radar"))
    exceso = v > vel["umbral_exceso_kmh"]
    tipo_esperado=F.when(exceso,regla["exceso"]["tipo_infraccion"]).otherwise(regla["normal"]["tipo_infraccion"])
    estado_esperado=F.when(exceso,regla["exceso"]["estado_pago"]).otherwise(regla["normal"]["estado_pago"])
    motivo=(F.when(F.col("id_multa").isNull()|(F.col("id_multa")<s["id_evento_min"]),"id_invalido")
        .when(F.col("fecha_hora").isNull(),"fecha_invalida")
        .when(~F.col("run_id").eqNullSafe(F.lit(run_id)),"run_invalido")
        .when(F.col("sector_vial").isNull()|~F.col("sector_vial").isin(*c["sectores"]),"sector_invalido")
        .when(sector_esperado.isNull(),"radar_invalido")
        .when(sector_esperado!=F.col("sector_vial"),"radar_sector_incompatible")
        .when(F.col("placa_hash").isNull()|~F.col("placa_hash").rlike("^[0-9a-f]{%d}$"%c["hash"]["longitud"]),"hash_invalido")
        .when(v.isNull()|F.isnan(v)|(F.abs(v)==float("inf"))|(v<vel["estacionamiento_kmh"]),"velocidad_invalida")
        .when(v>vel["maxima_valida_kmh"],"error_radar")
        .when(~F.col("tipo_infraccion").eqNullSafe(tipo_esperado),"tipo_incompatible")
        .when(~F.col("estado_pago").eqNullSafe(estado_esperado),"estado_incompatible")
        .when((~exceso)&m.isNotNull(),"valor_incompatible")
        .when(exceso&(m.isNull()|F.isnan(m)|~m.between(monto["min_usd"],monto["max_usd"])),"valor_invalido"))
    return df.withColumn("motivo_cuarentena",motivo)

def construir_flujos(spark,rutas,schema,c,run_id,max_files):
    df=(spark.readStream.schema(schema).option("maxFilesPerTrigger",max_files)
        .option("timestampFormat","yyyy-MM-dd'T'HH:mm:ss.SSSXXX").json(str(rutas["inbox"])))
    clasificado=clasificar(df,c,run_id)
    validos=clasificado.filter(F.col("motivo_cuarentena").isNull()).drop("motivo_cuarentena")
    exceso=F.col("velocidad_kmh")>c["velocidad"]["umbral_exceso_kmh"]
    alertas=(validos.filter(exceso).withColumn("alerta_procesada_en",F.current_timestamp()))
    cuarentena=clasificado.filter(F.col("motivo_cuarentena").isNotNull())
    ventanas=(validos.withWatermark("fecha_hora","10 seconds")
        .groupBy(F.window("fecha_hora","10 seconds"),"run_id","sector_vial")
        .agg(F.count("*").alias("n_eventos"),F.sum(F.when(exceso,1).otherwise(0)).alias("n_alertas"),
             F.round(F.avg("velocidad_kmh"),2).alias("velocidad_promedio_kmh"))
        .select(F.col("window.start").alias("ventana_inicio"),F.col("window.end").alias("ventana_fin"),
                "run_id","sector_vial","n_eventos","n_alertas","velocidad_promedio_kmh"))
    return {"alertas":alertas,"cuarentena":cuarentena,"ventanas":ventanas}

def iniciar(flujos,rutas):
    qs={}
    try:
        for nombre,df in flujos.items():
            qs[nombre]=(df.writeStream.queryName(nombre).format("parquet").outputMode("append")
                .option("path",str(rutas[nombre])).option("checkpointLocation",str(rutas["checkpoint"]/nombre))
                .trigger(processingTime="3 seconds").start())
        return qs
    except Exception:
        detener(qs); raise

def drenar(qs):
    for q in qs.values():
        if q.exception(): raise RuntimeError(str(q.exception()))
        q.processAllAvailable()
        if q.exception(): raise RuntimeError(str(q.exception()))

def detener(qs):
    for q in qs.values():
        if q.isActive: q.stop()

def guardar_csv(path,rows):
    if not rows: return
    with path.open("w",encoding="utf-8",newline="") as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)

def leer_parquet(spark,rutas,nombre,esquema):
    path=rutas[nombre]
    return spark.read.schema(esquema).parquet(str(path)) if path.exists() else spark.createDataFrame([],esquema)

def auditar(spark,rutas,flujos,c,run_id,manifest,qs,elapsed):
    """Resultados acumulados del mismo run, no suma de micro-lotes de consultas independientes."""
    archivos=sorted(rutas["inbox"].glob("lote_*.json"))
    esperadas=[]; rechazos=[]; radar=Counter(); motivo=Counter(); ids=set()
    total=normales=0
    for p in archivos:
        eventos=[json.loads(l) for l in p.read_text(encoding="utf-8").splitlines()]
        assert len(eventos)==manifest["eventos_por_radar_ciclo"], f"Lote incompleto {p}"
        for e in eventos:
            assert e["id_multa"] not in ids, "ID de entrada duplicado"
            ids.add(e["id_multa"]); total+=1; radar[e["id_radar"]]+=1
            error=motivo_python(e,c,run_id)
            if error: rechazos.append((e["id_multa"],error)); motivo[error]+=1
            elif e["velocidad_kmh"]>c["velocidad"]["umbral_exceso_kmh"]: esperadas.append(e["id_multa"])
            else: normales+=1
    assert len(archivos)==manifest["archivos_publicados"] and total==manifest["eventos_publicados"]
    assert len(radar)==len(c["catalogo_radares"]) and all(n==manifest["ciclos_objetivo"]*manifest["eventos_por_radar_ciclo"] for n in radar.values())
    dfs={k:leer_parquet(spark,rutas,k,flujos[k].schema) for k in flujos}
    actual=sorted(r.id_multa for r in dfs["alertas"].select("id_multa").collect())
    cuarentena=sorted((r.id_multa,r.motivo_cuarentena) for r in dfs["cuarentena"].select("id_multa","motivo_cuarentena").collect())
    assert actual==sorted(esperadas),"Alertas no coinciden con la referencia Python"
    assert cuarentena==sorted(rechazos),"Cuarentena no coincide con la referencia Python"
    ventanas=dfs["ventanas"].orderBy("ventana_inicio","sector_vial").collect()
    cerrados=sum(r.n_eventos for r in ventanas)
    validos=normales+len(actual)
    assert cerrados<=validos
    assert len({(r.run_id,r.sector_vial,r.ventana_inicio,r.ventana_fin) for r in ventanas})==len(ventanas)
    prog={k:list(q.recentProgress) for k,q in qs.items()}
    dur=[p["batchDuration"] for p in prog["alertas"] if p.get("numInputRows",0)>0 and "batchDuration" in p]
    tardios=sum(o.get("numRowsDroppedByWatermark",0) for p in prog["ventanas"] for o in p.get("stateOperators",[]))
    metrics={"version_contrato":c["version_contrato"],"pyspark":spark.version,"run_id":run_id,
             "estado_ejecucion":manifest["estado_ejecucion"],"ciclos":manifest["ciclos_objetivo"],
             "eventos_por_radar_ciclo":manifest["eventos_por_radar_ciclo"],"archivos_inbox":len(archivos),
             "eventos_totales":total,"eventos_por_radar":dict(sorted(radar.items())),
             "normales_validos":normales,"eventos_validos":validos,
             "alertas_esperadas":len(esperadas),"alertas_persistidas":len(actual),
             "cuarentena_esperada":len(rechazos),"cuarentena_persistida":len(cuarentena),
             "motivos_cuarentena":dict(motivo),"ventanas_cerradas":len(ventanas),
             "eventos_en_ventanas_cerradas":cerrados,
             "validos_no_en_ventanas_cerradas":validos-cerrados,
             "tardios_descartados_en_esta_sesion":tardios,
             "duracion_media_micro_lote_ms_sesion":round(statistics.mean(dur),2) if dur else None,
             "tiempo_sesion_s":round(elapsed,3),"validaciones_superadas":True}
    carpeta=rutas["evidencias"]
    (carpeta/"metricas_streaming.json").write_text(json.dumps(metrics,ensure_ascii=False,indent=2),encoding="utf-8")
    (carpeta/"progreso_consultas.json").write_text(json.dumps(prog,ensure_ascii=False,indent=2,default=str),encoding="utf-8")
    guardar_csv(carpeta/"ventanas.csv",[r.asDict() for r in ventanas])
    for k in ("alertas","cuarentena"):
        guardar_csv(carpeta/(k+"_muestra.csv"),[r.asDict() for r in dfs[k].orderBy("id_multa").limit(30).collect()])
    (carpeta/"manifiesto_streaming.json").write_text(json.dumps({
        "run_id":run_id,"estado_ejecucion":manifest["estado_ejecucion"],"version_contrato":c["version_contrato"],
        "eventos_totales":total,"alertas":len(actual),"cuarentena":len(cuarentena),"ventanas":len(ventanas),
        "ruta_alertas":f"data/streaming/{run_id}/alertas.parquet",
        "ruta_cuarentena":f"data/streaming/{run_id}/cuarentena.parquet",
        "ruta_ventanas":f"data/streaming/{run_id}/ventanas.parquet",
        "clave_alertas":["run_id","id_multa"],"clave_ventanas":["run_id","sector_vial","ventana_inicio","ventana_fin"],
        "fecha_utc":datetime.now(timezone.utc).isoformat()},ensure_ascii=False,indent=2),encoding="utf-8")
    print(json.dumps(metrics,ensure_ascii=False,indent=2),flush=True)
    return metrics

def ejecutar(root,storage,run_id,ciclos,max_files=36,timeout=600):
    if ciclos<1 or max_files<1 or timeout<=0: raise ValueError("Parámetros inválidos")
    rutas,schema,c=preparar(root,storage,run_id)
    limite=time.monotonic()+timeout
    while not rutas["inbox"].is_dir():
        if time.monotonic()>=limite: raise TimeoutError("No existe inbox; iniciar productor")
        time.sleep(1)
    spark=crear_spark(); spark.sparkContext.setLogLevel("WARN"); qs={}; inicio=time.monotonic()
    try:
        flujos=construir_flujos(spark,rutas,schema,c,run_id,max_files); qs=iniciar(flujos,rutas)
        ultimo={}
        while True:
            for k,q in qs.items():
                if q.exception(): raise RuntimeError(str(q.exception()))
                p=q.lastProgress
                if p and ultimo.get(k)!=p.get("batchId"):
                    ultimo[k]=p.get("batchId")
                    print(f"{k}: micro-lote {p.get('batchId')}, filas {p.get('numInputRows')}, ms {p.get('batchDuration')}",flush=True)
            if rutas["manifest"].exists():
                m=json.loads(rutas["manifest"].read_text(encoding="utf-8"))
                if m["estado"]=="completo" and m["ciclos_objetivo"]==ciclos: break
                if m["ciclos_objetivo"]>ciclos: raise ValueError("Objetivo consumidor menor al productor")
            if time.monotonic()>=limite: raise TimeoutError("Productor no completó el objetivo")
            time.sleep(2)
        drenar(qs)
        # Congelar consultas para auditar una instantánea estable; recentProgress se conserva.
        detener(qs)
        return auditar(spark,rutas,flujos,c,run_id,m,qs,time.monotonic()-inicio)
    finally:
        detener(qs); spark.stop()

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",default=str(Path(__file__).resolve().parents[1]))
    p.add_argument("--storage",required=True); p.add_argument("--run",required=True)
    p.add_argument("--ciclos",type=int,default=12); p.add_argument("--max-files-per-trigger",type=int,default=36)
    p.add_argument("--timeout",type=float,default=600)
    a=p.parse_args(); ejecutar(a.root,a.storage,a.run,a.ciclos,a.max_files_per_trigger,a.timeout)

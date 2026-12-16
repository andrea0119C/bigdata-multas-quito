"""A13-A24: Structured Streaming, alertas, cuarentena, ventanas y recuperación."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlparse
import csv
import json
import random
import platform
import os
import sys
import statistics
import threading
import time

from pyspark.sql import SparkSession, functions as F, types as T
from simulador_radares import (SECTORES, TIPOS, ESTADOS, ULTIMO_ID_HISTORICO,
    ahora, emitir, escribir_lote, generar_evento, siguiente_id, detener_productor)


def crear_spark():
    print("=== DIAGNÓSTICO DEL ENTORNO STREAMING ===")
    print(f"Sistema Operativo: {platform.system()} | Python: {sys.version.split()[0]} | CPU: {os.cpu_count()}")
    return (SparkSession.builder.appName("Multas Quito - Streaming S11")
            .master("local[2]")
            .config("spark.sql.session.timeZone", "America/Guayaquil")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.streaming.numRecentProgressUpdates", "100")
            .getOrCreate())


def preparar(root, nombre):
    root = Path(root).resolve()
    base = root / "data" / "streaming" / nombre
    rutas = {
        "inbox": base / "inbox",
        "alertas": base / "alertas.parquet",
        "cuarentena": base / "cuarentena.parquet",
        "ventanas": base / "ventanas.parquet",
        "checkpoint": root / "checkpoints" / nombre,
        "evidencias": root / "streaming" / "evidencias" / nombre,
    }
    for k in ("inbox", "checkpoint", "evidencias"):
        rutas[k].mkdir(parents=True, exist_ok=True)
    schema = T.StructType.fromJson(json.loads(
        (root / "dataset" / "schema_multas.json").read_text(encoding="utf-8")))
    return rutas, schema


def construir_flujos(spark, rutas, schema):
    df = (spark.readStream.schema(schema)
          .option("maxFilesPerTrigger", 2)
          .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX")
          .json(str(rutas["inbox"])))
    v = F.col("velocidad_kmh")
    m = F.col("valor_multa_usd")
    motivo = (F.when(F.col("id_multa").isNull() | (F.col("id_multa") <= ULTIMO_ID_HISTORICO), "id_invalido")
              .when(F.col("fecha_hora").isNull(), "fecha_invalida")
              .when(F.col("sector_vial").isNull() | ~F.col("sector_vial").isin(*SECTORES), "sector_invalido")
              .when(F.col("placa_hash").isNull() | ~F.col("placa_hash").rlike("^[0-9a-f]{16}$"), "hash_invalido")
              .when(F.col("tipo_infraccion").isNull() | ~F.col("tipo_infraccion").isin(*TIPOS), "tipo_invalido")
              .when(F.col("estado_pago").isNull() | ~F.col("estado_pago").isin(*ESTADOS), "estado_invalido")
              .when(v.isNull() | F.isnan(v) | (v < 0), "velocidad_invalida")
              .when(v > 250, "error_radar")
              .when(m.isNotNull() & (F.isnan(m) | ~m.between(46, 460)), "valor_invalido"))
    clasificado = df.withColumn("motivo_cuarentena", motivo)
    validos = clasificado.filter(F.col("motivo_cuarentena").isNull()).drop("motivo_cuarentena")
    alertas = validos.filter(v > 110).withColumn("alerta_procesada_en", F.current_timestamp())
    cuarentena = clasificado.filter(F.col("motivo_cuarentena").isNotNull())
    ventanas = (validos.withWatermark("fecha_hora", "10 seconds")
                .groupBy(F.window(F.col("fecha_hora"), "10 seconds"), "sector_vial")
                .agg(F.count("*").alias("n_eventos"),
                     F.sum(F.when(v > 110, 1).otherwise(0)).alias("n_alertas"),
                     F.round(F.avg(v), 2).alias("velocidad_promedio_kmh"))
                .select(F.col("window.start").alias("ventana_inicio"),
                        F.col("window.end").alias("ventana_fin"), "sector_vial",
                        "n_eventos", "n_alertas", "velocidad_promedio_kmh"))
    return {"alertas": alertas, "cuarentena": cuarentena, "ventanas": ventanas}


def iniciar(flujos, rutas):
    consultas = {}
    try:
        for nombre, df in flujos.items():
            consultas[nombre] = (df.writeStream.queryName(nombre)
                .format("parquet").outputMode("append")
                .option("path", str(rutas[nombre]))
                .option("checkpointLocation", str(rutas["checkpoint"] / nombre))
                .trigger(processingTime="3 seconds").start())
        return consultas
    except Exception:
        detener(consultas)
        raise


def drenar(consultas):
    for q in consultas.values():
        q.processAllAvailable()
        if q.exception():
            raise RuntimeError(str(q.exception()))


def detener(consultas):
    for q in consultas.values():
        if q.isActive:
            q.stop()


def progreso(consultas):
    return {nombre: list(q.recentProgress) for nombre, q in consultas.items()}


def motivo_esperado(e):
    # Regla independiente en Python para validar los resultados del productor.
    import re
    if not e["id_multa"] or e["id_multa"] <= ULTIMO_ID_HISTORICO: return "id_invalido"
    if not e["fecha_hora"]: return "fecha_invalida"
    if e["sector_vial"] not in SECTORES: return "sector_invalido"
    if not re.fullmatch(r"[0-9a-f]{16}", e["placa_hash"] or ""): return "hash_invalido"
    if e["tipo_infraccion"] not in TIPOS: return "tipo_invalido"
    if e["estado_pago"] not in ESTADOS: return "estado_invalido"
    v = e["velocidad_kmh"]
    if v is None or v < 0: return "velocidad_invalida"
    if v > 250: return "error_radar"
    m = e["valor_multa_usd"]
    if m is not None and not 46 <= m <= 460: return "valor_invalido"
    return None


def leer_eventos(rutas):
    return [json.loads(x) for p in sorted(rutas["inbox"].glob("*.json"))
            for x in p.read_text(encoding="utf-8").splitlines()]


def leer_parquet(spark, rutas, nombre):
    return spark.read.parquet(str(rutas[nombre]))


def snapshot(spark, rutas):
    return {
        "alertas": sorted(r.id_multa for r in leer_parquet(spark, rutas, "alertas").select("id_multa").collect()),
        "cuarentena": sorted(r.id_multa for r in leer_parquet(spark, rutas, "cuarentena").select("id_multa").collect()),
        "ventanas": sorted(tuple(r) for r in leer_parquet(spark, rutas, "ventanas").collect())
    }


def guardar_csv(path, rows):
    if not rows: return
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def latencia_alertas(spark, rutas, ids_principales):
    # Aproximación observable a evento -> commit Parquet: mtime del primer
    # manifiesto de _spark_metadata que contiene el archivo de la alerta.
    manifiestos = {}
    for log in sorted((rutas["alertas"] / "_spark_metadata").glob("*"),
                      key=lambda p: int(p.name.split(".")[0]) if p.name.split(".")[0].isdigit() else -1):
        if not log.is_file() or not log.name.split(".")[0].isdigit():
            continue
        for linea in log.read_text(encoding="utf-8").splitlines():
            if not linea.startswith("{"): continue
            dato = json.loads(linea)
            nombre = Path(unquote(urlparse(dato["path"]).path)).name
            manifiestos.setdefault(nombre, log.stat().st_mtime)
    filas = (leer_parquet(spark, rutas, "alertas")
             .select("id_multa", F.unix_millis("fecha_hora").alias("evento_ms"),
                     F.unix_millis("alerta_procesada_en").alias("proceso_ms"),
                     F.input_file_name().alias("archivo")).collect())
    salida = []
    for r in filas:
        if r.id_multa not in ids_principales: continue
        nombre = Path(unquote(urlparse(r.archivo).path)).name
        t = manifiestos.get(nombre)
        salida.append({"id_multa": r.id_multa,
                       "evento_a_inicio_microbatch_seg": round((r.proceso_ms-r.evento_ms)/1000, 3),
                       "evento_a_commit_seg_aprox": round(t-r.evento_ms/1000, 3) if t is not None else None})
    return salida


def ejecutar(root, nombre="demo", lotes=12, por_lote=500, intervalo=2, recuperar=False):
    spark = crear_spark()
    spark.sparkContext.setLogLevel("WARN")
    rutas, schema = preparar(root, nombre)
    existentes = list(rutas["inbox"].glob("*.json"))
    if existentes and not recuperar:
        spark.stop()
        raise RuntimeError("La ejecución ya contiene eventos. Usa otro nombre o --recover-only; no borres checkpoints.")
    qs = {}
    vista = None
    try:
        flujos = construir_flujos(spark, rutas, schema)
        qs = iniciar(flujos, rutas)
        if recuperar:
            drenar(qs)
            print("Recuperación: ", {k: q.lastProgress for k, q in qs.items()})
            print("Alertas persistidas:", leer_parquet(spark, rutas, "alertas").count())
            return
        # Vista de demostración de clase: memory + complete + Spark SQL.
        # Es independiente de las ventanas en Parquet (append + watermark).
        vista = (flujos["ventanas"].writeStream
                 .format("memory").queryName("resumen_ventanas")
                 .outputMode("complete").trigger(processingTime="3 seconds").start())
        inicio_id = siguiente_id(rutas["inbox"])
        datos = []
        errores = []
        def productor():
            try: datos.extend(emitir(rutas["inbox"], inicio_id, lotes, por_lote, intervalo))
            except Exception as exc: errores.append(exc)
        detener_productor.clear()
        hilo = threading.Thread(target=productor, name="fotorradares", daemon=True)
        t_inicio = time.perf_counter()
        hilo.start()
        monitoreo = []
        for ciclo in range(1, 5):
            time.sleep(5)
            p = vista.lastProgress
            if p is not None and "batchDuration" in p:
                registro = {"ciclo": ciclo, "batchId": p["batchId"],
                            "numInputRows": p.get("numInputRows", 0),
                            "batchDuration_ms": p["batchDuration"]}
                monitoreo.append(registro)
                print(f"--- Ciclo {ciclo} | Batch ID: {registro['batchId']} | Filas lote: {registro['numInputRows']} | Duración: {registro['batchDuration_ms']} ms ---")
            else:
                print(f"--- Ciclo {ciclo} | Esperando primer micro-lote... ---")
            spark.sql("""
                SELECT ventana_inicio, ventana_fin, sector_vial,
                       n_eventos, n_alertas, velocidad_promedio_kmh
                FROM resumen_ventanas
                ORDER BY ventana_inicio DESC, n_eventos DESC
            """).show(10, truncate=False)
        hilo.join()
        detener_productor.set()
        vista.processAllAvailable()
        vista.stop()
        vista = None
        if errores: raise errores[0]
        drenar(qs)
        # Avanzar event time, no inventar un timestamp del futuro.
        ultima = max(datetime.fromisoformat(e["fecha_hora"]) for e in datos if e["fecha_hora"])
        time.sleep(max(0, (ultima + timedelta(seconds=21) - ahora()).total_seconds()))
        rng = random.Random(43)
        pulso = generar_evento(inicio_id + len(datos), rng, velocidad=105, sector="Ruta Viva")
        escribir_lote(rutas["inbox"], "prueba_avance_watermark", [pulso])
        drenar(qs)
        primero = min(datetime.fromisoformat(e["fecha_hora"]) for e in datos if e["fecha_hora"])
        tardio = generar_evento(pulso["id_multa"]+1, rng, primero-timedelta(seconds=60),
                                  velocidad=135, sector="Simón Bolívar")
        escribir_lote(rutas["inbox"], "prueba_evento_tardio", [tardio])
        drenar(qs)
        avances = progreso(qs)
        detener(qs)
        antes = snapshot(spark, rutas)
        tiempo_observacion = time.perf_counter() - t_inicio
        eventos = leer_eventos(rutas)
        esperadas = sorted(e["id_multa"] for e in eventos if motivo_esperado(e) is None and e["velocidad_kmh"]>110)
        cuarentena_esperada = sorted(e["id_multa"] for e in eventos if motivo_esperado(e) is not None)
        total_ventanas = sum(r[3] for r in antes["ventanas"]) # orden: inicio, fin, sector, n_eventos
        validos_principales = sum(motivo_esperado(e) is None for e in datos)
        # Validación completa de alertas/errores; ventana del pulso queda abierta.
        assert antes["alertas"] == esperadas, "Diferencia en IDs de alertas"
        assert antes["cuarentena"] == cuarentena_esperada, "Diferencia en IDs de cuarentena"
        assert total_ventanas == validos_principales, (total_ventanas, validos_principales)
        assert tardio["id_multa"] in antes["alertas"], "El flujo A no usa watermark"
        caidos = sum(o.get("numRowsDroppedByWatermark", 0) for p in avances["ventanas"] for o in p.get("stateOperators", []))
        assert caidos >= 1, "No se observó descarte por watermark"
        print("[PRUEBA] Reinicio con los mismos checkpoints, sin reprocesar archivos.")
        qs = iniciar(construir_flujos(spark, rutas, schema), rutas)
        drenar(qs)
        avances_recuperacion = progreso(qs)
        detener(qs)
        despues = snapshot(spark, rutas)
        assert antes == despues, "El reinicio modificó las salidas"
        latencias = latencia_alertas(spark, rutas, {e["id_multa"] for e in datos})
        reales = [r["evento_a_commit_seg_aprox"] for r in latencias if r["evento_a_commit_seg_aprox"] is not None]
        metricas = {"pyspark":spark.version,"lotes":lotes,"eventos_por_lote":por_lote,
            "intervalo_seg":intervalo,"trigger_seg":3,"ciclos_monitoreo":4,
            "tiempo_observacion_seg":round(tiempo_observacion,3),
            "duracion_media_micro_lote_ms":round(statistics.mean({m["batchId"]:m["batchDuration_ms"] for m in monitoreo}.values()),2) if monitoreo else None,"eventos_principales":len(datos),"eventos_control":2,
            "eventos_totales":len(eventos),"alertas_esperadas":len(esperadas),"alertas_persistidas":len(antes["alertas"]),
            "cuarentena_esperada":len(cuarentena_esperada),"cuarentena_persistida":len(antes["cuarentena"]),
            "motivos_cuarentena":dict(Counter(motivo_esperado(e) for e in eventos if motivo_esperado(e))),
            "ventanas_cerradas":len(antes["ventanas"]),"eventos_validos_principales":validos_principales,
            "eventos_en_ventanas_cerradas":total_ventanas,"eventos_tardios_descartados_por_watermark":caidos,
            "id_tardio":tardio["id_multa"],"tardio_en_alertas":True,"reinicio_sin_duplicados":True,
            "latencia_commit_muestras":len(reales),
            "latencia_commit_promedio_seg":round(statistics.mean(reales),3) if reales else None,
            "latencia_commit_max_seg":round(max(reales),3) if reales else None}
        carpeta = rutas["evidencias"]
        (carpeta / "metricas_streaming.json").write_text(json.dumps(metricas, indent=2, ensure_ascii=False), encoding="utf-8")
        (carpeta / "progreso_consultas.json").write_text(json.dumps({"primera_ejecucion":avances,"recuperacion":avances_recuperacion}, indent=2, default=str), encoding="utf-8")
        guardar_csv(carpeta/"monitoreo_en_vivo.csv", monitoreo)
        guardar_csv(carpeta/"latencia_alertas.csv", latencias)
        guardar_csv(carpeta/"alertas_muestra.csv", [r.asDict() for r in leer_parquet(spark,rutas,"alertas").orderBy("id_multa").limit(30).collect()])
        guardar_csv(carpeta/"cuarentena_muestra.csv", [r.asDict() for r in leer_parquet(spark,rutas,"cuarentena").orderBy("id_multa").limit(30).collect()])
        guardar_csv(carpeta/"ventanas.csv", [r.asDict() for r in leer_parquet(spark,rutas,"ventanas").orderBy("ventana_inicio","sector_vial").collect()])
        (carpeta/"muestra_eventos.json").write_text(json.dumps(datos[:6],indent=2,ensure_ascii=False),encoding="utf-8")
        print(json.dumps(metricas,indent=2,ensure_ascii=False))
        print("Evidencias:", carpeta)
        return metricas
    finally:
        detener_productor.set()
        if vista is not None and vista.isActive:
            vista.stop()
        detener(qs)
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--run", default="demo")
    parser.add_argument("--lotes", type=int, default=12)
    parser.add_argument("--por-lote", type=int, default=500)
    parser.add_argument("--intervalo", type=float, default=2)
    parser.add_argument("--recover-only", action="store_true")
    args=parser.parse_args()
    ejecutar(args.root,args.run,args.lotes,args.por_lote,args.intervalo,args.recover_only)

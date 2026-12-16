import argparse
import csv
import io
import json
import time
from contextlib import redirect_stdout
from decimal import Decimal
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default="/project")
    parser.add_argument("--raw", default="/project/data/raw/multas_batch.parquet")
    parser.add_argument("--curated", default="")
    parser.add_argument("--quarantine", default="")
    parser.add_argument("--evidencias", default="/evidencias")
    args = parser.parse_args()
    root, salida = Path(args.root), Path(args.evidencias)
    salida.mkdir(parents=True, exist_ok=True)
    assert Path(args.raw).exists(), f"No existe el histórico: {args.raw}"
    spark = (SparkSession.builder.appName("EPN_S10_Validacion_Persona5")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.session.timeZone", "America/Guayaquil").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    pruebas, tiempos = [], {}
    def prueba(nombre, observado, esperado, cumple=None):
        ok = observado == esperado if cumple is None else bool(cumple)
        pruebas.append({"prueba": nombre, "observado": str(observado),
                        "esperado": str(esperado), "estado": "OK" if ok else "FALLO"})
        print(f"{'OK' if ok else 'FALLO'} | {nombre}: observado={observado}; esperado={esperado}", flush=True)
    try:
        print("=== FASE 1: LECTURA PARQUET Y ESQUEMA ===")
        t0 = time.perf_counter()
        raw = spark.read.parquet(args.raw)
        tiempos["metadatos_seg"] = time.perf_counter() - t0
        raw.printSchema()
        print("Particiones lógicas:", raw.rdd.getNumPartitions())
        raw.show(5, truncate=False)
        schema = T.StructType.fromJson(json.loads((root/"dataset/schema_multas.json").read_text(encoding="utf-8")))
        real = {f.name:f.dataType.simpleString() for f in raw.schema.fields}
        esperado = {f.name:f.dataType.simpleString() for f in schema.fields}
        prueba("RAW: esquema compartido", real, esperado)
        if real != esperado:
            raise ValueError("La estructura Parquet no coincide con el esquema original.")

        print("\n=== FASE 2: PROFILING RAW ===")
        t0=time.perf_counter()
        perfil = raw.agg(
            F.count("*").alias("filas_raw"),
            F.countDistinct("id_multa").alias("ids_unicos"),
            F.min("id_multa").alias("id_minimo"), F.max("id_multa").alias("id_maximo"),
            F.sum(F.when(F.col("valor_multa_usd").isNull(),1).otherwise(0)).alias("nulos_valor"),
            F.sum(F.when(F.col("velocidad_kmh")>250,1).otherwise(0)).alias("radar_invalido"),
            F.sum(F.when((F.col("estado_pago")=="Anulada") & F.col("valor_multa_usd").isNull(),1).otherwise(0)).alias("anuladas_sin_valor"),
            F.sum(F.when(F.col("placa_hash").isNull() | ~F.col("placa_hash").rlike("^[0-9a-f]{16}$"),1).otherwise(0)).alias("hash_invalidos")
        ).first().asDict()
        tiempos["profiling_seg"]=time.perf_counter()-t0
        perfil["duplicados_por_id"]=perfil["filas_raw"]-perfil["ids_unicos"]
        ref=dict(filas_raw=5005000,ids_unicos=5000000,id_minimo=1,id_maximo=5000000,
                 nulos_valor=250436,radar_invalido=49936,anuladas_sin_valor=12449,
                 hash_invalidos=0,duplicados_por_id=5000)
        for k,v in ref.items():
            prueba("RAW: "+k,perfil[k],v)
        print("Tiempo profiling:", round(tiempos["profiling_seg"],4), "s")
        raw.select([F.sum(F.when(F.col(c).isNull(),1).otherwise(0)).alias(c) for c in raw.columns]).show()

        print("\n=== FASE 3: CONCILIACIÓN DE RESÚMENES BATCH ===")
        prueba("Conciliación documentada RAW a Curated",5005000-5000-49894-12305,4937801)
        ref_sum=dict(total_multas=4937801,multas_pagadas=2642400,pagadas_valor_conocido=2510233,
                     pagadas_valor_desconocido=132167,multas_valor_imputado=235398)
        monto=Decimal("565913898.29")
        for nombre,clave,num in [("corredor","sector_vial",6),("hora","hora",24),("tipo","tipo_infraccion",4)]:
            df=spark.read.option("header",True).option("inferSchema",True).csv(str(root/"batch/evidencias"/f"resumen_por_{nombre}.csv"))
            df.show(num,truncate=False)
            prueba(f"{nombre}: grupos",df.select(clave).distinct().count(),num)
            prueba(f"{nombre}: filas",df.count(),num)
            prueba(f"{nombre}: pagadas conciliadas",df.filter(F.col("multas_pagadas")!=F.col("pagadas_valor_conocido")+F.col("pagadas_valor_desconocido")).count(),0)
            sumas=df.agg(*[F.sum(c).alias(c) for c in ref_sum],
                         F.sum(F.col("recaudacion_usd").cast("decimal(20,2)")).alias("recaudacion")).first().asDict()
            for k,v in ref_sum.items(): prueba(f"{nombre}: {k}",sumas[k],v)
            prueba(f"{nombre}: recaudación USD",sumas["recaudacion"],monto,
                   abs(sumas["recaudacion"]-monto)<=Decimal("0.005")*(num+1))
            if nombre=="hora":
                prueba("Horas 0 a 23",sorted(r.hora for r in df.select("hora").collect()),list(range(24)))
        print("\n=== FASE 4: CAPAS OPCIONALES (SOLO LECTURA) ===")
        capas=[]
        if args.curated:
            cur=spark.read.parquet(args.curated)
            c=cur.agg(F.count("*").alias("filas"),F.countDistinct("id_multa").alias("ids"),
                      F.sum(F.when(F.col("velocidad_kmh")>250,1).otherwise(0)).alias("radar"),
                      F.sum(F.when(F.col("valor_multa_usd").isNull(),1).otherwise(0)).alias("nulos"),
                      F.sum(F.when((F.col("estado_pago")=="Pagada") & F.col("valor_multa_usd_original").isNotNull(),
                                   F.col("valor_multa_usd_original").cast("decimal(20,2)")).otherwise(F.lit(0))).alias("recaudacion")).first().asDict()
            for k,v in dict(filas=4937801,ids=4937801,radar=0,nulos=0,recaudacion=monto).items(): prueba("Curated: "+k,c[k],v)
            particiones=sorted(p.name for p in Path(args.curated).iterdir() if p.is_dir() and p.name.startswith("sector_vial="))
            prueba("Curated: particiones físicas",len(particiones),6)
            capas.append("Curated")
        else:
            print("Curated: no auditada directamente (ruta no configurada).")
        if args.quarantine:
            cuar=spark.read.parquet(args.quarantine)
            prueba("Quarantine: filas",cuar.count(),49894)
            if args.curated:
                prueba("Curated/Quarantine: IDs comunes",cur.select("id_multa").join(cuar.select("id_multa"),"id_multa","inner").count(),0)
            capas.append("Quarantine")
        else:
            print("Quarantine: no auditada directamente (ruta no configurada).")

        print("\n=== FASE 5: PLAN FÍSICO Y EQUIVALENCIA SQL ===")
        capa="Curated" if args.curated else "RAW"
        fuente=cur if args.curated else raw
        consulta=(fuente.filter((F.col("sector_vial")=="Simón Bolívar") & (F.col("estado_pago")=="Pagada"))
                  .groupBy("tipo_infraccion").agg(F.count("*").alias("total")).orderBy("tipo_infraccion"))
        buffer=io.StringIO()
        with redirect_stdout(buffer): consulta.explain("formatted")
        plan=buffer.getvalue()
        print(plan)
        (salida/"plan_fisico_p5.txt").write_text(plan,encoding="utf-8")
        t0=time.perf_counter(); a=consulta.collect(); tiempos["dataframe_seg"]=time.perf_counter()-t0
        fuente.createOrReplaceTempView("multas_p5")
        t0=time.perf_counter()
        b=spark.sql("""SELECT tipo_infraccion, COUNT(*) AS total FROM multas_p5
            WHERE sector_vial='Simón Bolívar' AND estado_pago='Pagada'
            GROUP BY tipo_infraccion ORDER BY tipo_infraccion""").collect()
        tiempos["sql_seg"]=time.perf_counter()-t0
        prueba("Equivalencia DataFrame y SparkSQL",a,b)
        print("Capa consultada:",capa,"PushedFilters:", "PushedFilters" in plan,"Exchange:", "Exchange" in plan)
        print("\n=== FASE 6: EVIDENCIAS ===")
        with (salida/"validaciones_batch_p5.csv").open("w",encoding="utf-8",newline="") as f:
            w=csv.DictWriter(f,fieldnames=["prueba","observado","esperado","estado"]); w.writeheader(); w.writerows(pruebas)
        fallos=sum(r["estado"]=="FALLO" for r in pruebas)
        (salida/"metricas_validacion_batch_p5.json").write_text(json.dumps({
            "perfil_raw":perfil,"tiempos":tiempos,"capas_verificadas_directamente":capas,
            "capa_consulta":capa,"pruebas_ok":len(pruebas)-fallos,"pruebas_fallo":fallos
        },ensure_ascii=False,indent=2,default=str),encoding="utf-8")
        print(f"Pruebas OK: {len(pruebas)-fallos} | Fallos: {fallos} | Evidencias: {salida}")
        if fallos: raise RuntimeError("Revisar diferencias antes de publicar.")
    finally:
        spark.stop()


if __name__=="__main__":
    main()

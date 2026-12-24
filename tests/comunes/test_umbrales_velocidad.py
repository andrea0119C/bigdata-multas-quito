"""Prueba lógica común del contrato para velocidad Streaming (no produce eventos oficiales).
Ejecutar desde la raíz: python tests/comunes/test_umbrales_velocidad.py
Requiere PySpark 4.0.5 y Java >= 17.
"""
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T

ROOT = Path(__file__).resolve().parents[2]
contrato = json.loads((ROOT / "dataset/contrato_datos.json").read_text(encoding="utf-8"))
velocidad = contrato["velocidad"]
minima = velocidad["estacionamiento_kmh"]
umbral = velocidad["umbral_exceso_kmh"]
maxima = velocidad["maxima_valida_kmh"]
paso = 10 ** (-velocidad["precision_decimales"])

casos = [
    ("cero", minima, "normal"),
    ("umbral", umbral, "normal"),
    ("supera_umbral", round(umbral + paso, 2), "alerta"),
    ("exceso_intermedio", (umbral + maxima) / 2, "alerta"),
    ("maximo_valido", maxima, "alerta"),
    ("supera_maximo", round(maxima + paso, 2), "cuarentena"),
    ("negativo", -paso, "cuarentena"),
    ("nulo", None, "cuarentena"),
    ("nan", float("nan"), "cuarentena"),
    ("infinito_positivo", float("inf"), "cuarentena"),
    ("infinito_negativo", float("-inf"), "cuarentena"),
]

spark = SparkSession.builder.master("local[2]").appName("PruebaUmbralesComunes").getOrCreate()
try:
    schema = T.StructType([T.StructField("caso", T.StringType(), False),
                           T.StructField("velocidad_kmh", T.DoubleType(), True),
                           T.StructField("esperado", T.StringType(), False)])
    df = spark.createDataFrame(casos, schema)
    vel = F.col("velocidad_kmh")
    invalida = vel.isNull() | F.isnan(vel) | (F.abs(vel) == float("inf")) | (vel < minima) | (vel > maxima)
    prueba = df.withColumn("observado", F.when(invalida, "cuarentena")
                          .when(vel > umbral, "alerta").otherwise("normal"))
    prueba = prueba.withColumn("resultado", F.when(F.col("esperado") == F.col("observado"), "PASS").otherwise("FAIL"))
    filas = prueba.collect()
    for r in filas:
        print(r.caso, r.velocidad_kmh, r.esperado, r.observado, r.resultado)
    assert all(r.resultado == "PASS" for r in filas)
    print(f"{len(filas)}/{len(filas)} casos correctos. Prueba lógica del contrato, no integración Streaming.")
finally:
    spark.stop()

# Generación del dataset de multas vehiculares de Quito

## Objetivo

Generar un histórico de multas sintéticas mediante PySpark,
aplicando reglas de calidad y garantizando la reproducibilidad
del dataset.

## Configuración

| Parámetro | Valor |
|---|---|
| Registros base | 5.000.000 |
| Registros totales | 5.005.000 |
| Semilla | 42 |
| Particiones de generación | 8 |
| Formato | Apache Parquet |
| PySpark | 4.0.5 |
| Algoritmo hash | SHA-256 truncado a 16 caracteres |

## Correcciones S12

- Estacionamiento: 0 km/h.
- Exceso Velocidad: 110,01–140 km/h.
- Pico y Placa y Semáforo Rojo: 30–100 km/h.
- Ruido de radar: 251–350 km/h, exclusivamente en movimiento.
- Contrato de datos compartido entre los módulos.

## Resultados de validación

- 5.000.000 identificadores únicos.
- 5.000 duplicados intencionales.
- 250.436 montos nulos.
- 50.014 velocidades inválidas.
- 0 estacionamientos incorrectos.
- 0 filas fuera del dominio de generación.

## Archivos

| Archivo | Descripción |
|---|---|
| 01_Generacion_Dataset_Multas_Quito.ipynb | Generación y auditoría del histórico. |
| contrato_datos.json | Contrato común versionado. |
| schema_multas.json | Esquema de los ocho atributos originales. |
| muestra_multas.parquet | Muestra oficial de 10.010 registros. |
| metricas_dataset.json | Resultados de la auditoría. |
| manifiesto_dataset.json | Versión y trazabilidad del histórico. |
| diccionario_datos.md | Descripción de atributos y dominios. |

## Dataset completo

[Descargar histórico corregido](https://drive.google.com/drive/folders/1Lk8eloIugb2z7nvwfxiK1N_BpeXVBaMc?usp=sharing)

Descargar la carpeta completa multas_batch.parquet y colocarla
en data/raw/multas_batch.parquet/.

## Ejecución e integración

Abrir el notebook en Colab y cargar el contrato y esquema
compartidos. Utilizar el modo muestra para pruebas o completo
para generar el histórico definitivo.

Los integrantes deben utilizar la versión oficial registrada
en el manifiesto, sin regenerar los datos de manera independiente.
No subir el Parquet completo a GitHub.

```python
df = spark.read.parquet("data/raw/multas_batch.parquet")
```


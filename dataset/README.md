# Generación del dataset de multas vehiculares de Quito

Dataset y calidad de datos.

## Objetivo

Generar un conjunto masivo de multas vehiculares sintéticas
mediante PySpark, garantizando la reproducibilidad y
compatibilidad con los módulos Batch, Streaming y NoSQL.

## Configuración del dataset

| Parámetro | Valor |
|---|---|
| Registros base | 5.000.000 |
| Registros totales | 5.005.000 |
| Semilla | 42 |
| Particiones de generación | 8 |
| Formato | Apache Parquet |
| Zona horaria | America/Guayaquil |
| Algoritmo hash | SHA-256 truncado |

## Archivos del módulo

| Archivo | Descripción |
|---|---|
| 01_Generacion_Dataset_Multas_Quito.ipynb | Notebook de generación y validación. |
| schema_multas.json | Esquema compartido de los ocho atributos. |
| muestra_multas.parquet | Muestra de 10.010 registros para pruebas. |
| metricas_dataset.json | Métricas de calidad y rendimiento. |
| diccionario_datos.md | Descripción de atributos y dominios. |

## Instrucciones de ejecución

1. Abrir el notebook en Google Colab.
2. Instalar la versión de PySpark registrada en las métricas.
3. Ejecutar las celdas en orden.
4. Verificar los resultados de generación y calidad.
5. Respaldar los datos generados en Google Drive.

## Almacenamiento del dataset completo

El histórico contiene 5.005.000 registros y se encuentra
almacenado en Google Drive.

[Descargar dataset completo en formato Parquet](https://drive.google.com/drive/folders/1GvQBvCDRiqZGOi6IQ4zhXaPK1ixA4_nC?usp=sharing)

La carpeta descargada debe colocarse en:

data/raw/multas_batch.parquet/

Todos los integrantes deben utilizar este mismo histórico
para garantizar la consistencia de los resultados.

No se debe modificar el dataset original ni subirlo
directamente al repositorio.

## Integración con Batch

El módulo Batch debe utilizar el histórico original mediante:

```python
df = spark.read.parquet("./data/raw/multas_batch.parquet")
```

Los datos originales deben conservarse sin modificaciones.

## Integración con Streaming

El módulo Streaming debe utilizar el esquema compartido
y mantener la misma lógica de generación de placa_hash.

Los nuevos identificadores de multas deben ser únicos y
no coincidir con los identificadores del histórico.

## Reproducibilidad

Se mantiene la semilla 42, ocho particiones de generación
y la configuración registrada en el notebook.

Se recomienda utilizar el mismo histórico respaldado en
Google Drive para garantizar la consistencia entre módulos.

## Actividades realizadas

- A02: Definición del esquema.
- A03: Generación de cinco millones de multas.
- A04: SHA-256 y ruido controlado.
- A05: Almacenamiento en Parquet.
- A11: Validación y registro de métricas.
- A12: Contribución a la documentación del proyecto.

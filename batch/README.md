# Procesamiento por lotes de multas vehiculares en Quito

Batch, optimización y preparación de datos históricos — Persona 2.

## Objetivo

Procesar el histórico sintético generado por el módulo [`dataset`](../dataset/README.md) mediante PySpark. El flujo elimina duplicados, trata valores nulos, detecta atípicos con IQR, separa errores de radar y genera una capa Curated particionada por corredor vial con resúmenes históricos reutilizables por MongoDB, el dashboard y las siguientes etapas del proyecto.

## Configuración de la ejecución

| Parámetro | Valor |
|---|---|
| Entorno | Google Colab, CPU (2 núcleos) |
| Python | 3.13.18 |
| PySpark | 4.0.5 |
| Java | OpenJDK 21.0.13.1 |
| Master | `local[*]` |
| Particiones de intercambio | 8 |
| Memoria de driver configurada | 4 GB |
| Zona horaria | `America/Guayaquil` |
| Modo de ejecución | Histórico completo |
| Formato de entrada y salida | Apache Parquet |

## Archivos del módulo

| Archivo | Descripción |
|---|---|
| [`02_Procesamiento_Batch.ipynb`](02_Procesamiento_Batch.ipynb) | Notebook ejecutado con el histórico completo. |
| [`metricas_batch.json`](evidencias/metricas_batch.json) | Conteos, indicadores, IQR, tiempos y validaciones. |
| [`plan_fisico.txt`](evidencias/plan_fisico.txt) | Plan generado por `explain("formatted")`. |
| [`resumen_por_corredor.csv`](evidencias/resumen_por_corredor.csv) | Resumen de seis corredores viales. |
| [`resumen_por_hora.csv`](evidencias/resumen_por_hora.csv) | Resumen de las 24 horas del día. |
| [`resumen_por_tipo.csv`](evidencias/resumen_por_tipo.csv) | Resumen de los cuatro tipos de infracción. |

## Instrucciones de ejecución

1. Abrir el notebook en Google Colab con un entorno de CPU.
2. Ejecutar la preparación del entorno; el notebook instala PySpark 4.0.5 si es necesario.
3. En la primera celda de código de la **Fase 1**, usar `MODO = "muestra"` para una prueba con 10.010 registros descargados del repositorio, o `MODO = "completo"` para el histórico compartido por Persona 1.
4. Para el histórico en Google Drive, usar `USAR_DRIVE = True` y ajustar `RUTA_DRIVE` a la carpeta Parquet accesible desde la cuenta del integrante. Alternativamente, usar `USAR_DRIVE = False` y colocar el histórico en `data/raw/multas_batch.parquet/` dentro de la carpeta de trabajo.
5. Ejecutar todas las celdas en orden. Las salidas de la muestra y del histórico se guardan por separado.
6. En la sección de descarga y respaldo, activar `DESCARGAR_EVIDENCIAS` si se desea obtener el ZIP de evidencias. Activar `RESPALDAR_SALIDAS_DRIVE` solo en modo completo y cuando se quiera conservar una copia de las capas generadas en Drive.

El flujo no modifica el histórico original ni publica automáticamente contenido en GitHub.

## Capas de datos e integración

| Capa | Ruta relativa de referencia | Función |
|---|---|---|
| Raw | `data/raw/multas_batch.parquet/` | Histórico original de Persona 1, de solo lectura durante Batch. |
| Quarantine | `data/quarantine/batch/multas_cuarentena.parquet/` | Registros con errores de radar u otras inconsistencias, con el motivo de cuarentena. |
| Curated | `data/curated/multas_limpias.parquet/` | Registros depurados, particionados físicamente por `sector_vial`. |
| Resúmenes | `data/curated/resumenes/` | Agregaciones reutilizables (`por_corredor`, `por_hora`, `por_tipo`, `diario_corredor_hora_tipo`). |

Las capas Parquet masivas no se almacenan en GitHub; se respaldan y comparten con el equipo mediante Drive. El esquema base se conserva y Curated añade `atipico_iqr`, `valor_multa_usd_original` y `valor_multa_imputado` como metadatos de calidad.

## Resultados de la ejecución completa

### A06 — Limpieza y tratamiento de nulos

| Indicador | Registros |
|---|---:|
| Filas RAW | 5.005.000 |
| Identificadores únicos RAW | 5.000.000 |
| Duplicados eliminados | 5.000 |
| Filas después de deduplicar | 5.000.000 |
| Valores nulos RAW en `valor_multa_usd` | 250.436 |
| Anuladas sin valor RAW | 12.449 |
| Anuladas sin valor descartadas después de cuarentena | 12.305 |
| Importes imputados en Curated | 235.398 |
| Mediana utilizada para imputación | 252,87 USD |

Se eliminan copias exactas y se verifica que no queden identificadores repetidos con valores contradictorios. Los valores nulos recuperables se imputan con la mediana de montos observados válidos y se conserva una marca para distinguirlos. La recaudación utiliza únicamente montos originales conocidos de multas pagadas; no incluye importes imputados.

### A07 — IQR y cuarentena

| Indicador | Resultado |
|---|---:|
| Q1 | 53,53 km/h |
| Q3 | 94,89 km/h |
| IQR | 41,36 km/h |
| Límite inferior | −8,51 km/h |
| Límite superior | 156,93 km/h |
| Atípicos estadísticos después de deduplicar | 49.894 |
| Velocidades > 250 km/h después de deduplicar | 49.894 |
| Registros en cuarentena | 49.894 |

El IQR detectó todos los errores de radar presentes después de eliminar duplicados. Se aplica la regla obligatoria de cuarentena por velocidades superiores a 250 km/h, independientemente de la clasificación estadística. De los registros en cuarentena, 138 también eran multas anuladas sin valor, por lo que no se vuelven a contabilizar como descartes.

### A08 — Conciliación y persistencia

```text
5.005.000 filas RAW
    − 5.000 duplicados
    − 49.894 filas en cuarentena
    − 12.305 anuladas sin valor descartadas
  = 4.937.801 filas Curated
```

La capa Curated conserva el 98,66 % de las filas físicas del RAW y contiene 4.937.801 identificadores únicos. No quedan importes nulos en el campo tratado ni lecturas de radar superiores a 250 km/h. Los 235.398 importes imputados permanecen en Curated; no se contabilizan como filas eliminadas.

### A09 — Agregaciones históricas

| Agrupación | Grupos generados |
|---|---:|
| Corredor vial | 6 |
| Hora local | 24 |
| Tipo de infracción | 4 |
| Fecha, corredor, hora y tipo | 192.225 |

Los cuatro resúmenes concilian con 4.937.801 multas depuradas, de las cuales 2.642.400 están pagadas. Existe monto original conocido para 2.510.233 de las multas pagadas y monto desconocido para 132.167. La suma de recaudación observada es de 565.913.898,29 USD en el escenario sintético depurado. Los CSV de los tres primeros resúmenes están disponibles en `evidencias/`.

### A10 — Particionamiento y auditoría del plan físico

La escritura con `partitionBy("sector_vial")` generó seis directorios físicos, cada uno con ocho archivos Parquet (48 archivos en total). El plan físico de la consulta por corredor y estado de pago muestra:

- `PartitionFilters`: selección de la partición de Simón Bolívar.
- `PushedFilters`: filtro `estado_pago = 'Pagada'` enviado al lector Parquet.
- `Exchange`: redistribución por `tipo_infraccion` para la agrupación.

El plan se obtuvo antes de la acción y reporta un `AdaptiveSparkPlan` no final. La consulta mediante DataFrame y su equivalente en SparkSQL produjeron resultados idénticos. Los tiempos corresponden a una ejecución, no a un benchmark controlado.

### A11 — Tiempos y validaciones

| Fase medida | Tiempo (s) |
|---|---:|
| Lectura de metadatos | 7,0956 |
| Auditoría RAW | 29,6723 |
| Deduplicación | 44,8280 |
| IQR | 9,6489 |
| Clasificación | 37,8316 |
| Escritura de cuarentena | 7,0255 |
| Imputación y control | 41,5371 |
| Escritura Curated | 30,0468 |
| Escritura de resúmenes | 27,5343 |
| Consulta DataFrame | 3,1129 |
| Consulta SparkSQL | 2,0936 |
| Validaciones finales | 4,8416 |
| Tiempo total desde lectura | 288,4608 |

El tiempo total incluye acciones intermedias y otras operaciones de las fases. No equivale necesariamente a la suma de los tiempos parciales. Los conteos iniciales coinciden con las métricas del módulo [`dataset`](../dataset/metricas_dataset.json): 5.005.000 filas, 5.000.000 IDs únicos, 5.000 duplicados adicionales, 250.436 nulos, 49.936 velocidades inválidas y 12.449 anuladas sin valor. El número de errores de radar se reduce a 49.894 después de deduplicar.

Se superaron las comprobaciones de unicidad, conciliación de filas, disyunción Curated–Quarantine, persistencia, montos tratados, umbral de velocidad, consistencia de los resúmenes y equivalencia con SparkSQL.

## Actividades realizadas

- A06: eliminación de duplicados, tratamiento de nulos y descarte de anuladas sin valor.
- A07: aplicación del IQR y separación de lecturas inválidas de radar.
- A08: consumo de Raw y generación de Quarantine y Curated.
- A09: agregaciones históricas por corredor, hora y tipo de infracción.
- A10: particionamiento físico por corredor y análisis del plan de Spark.
- A11: registro de tiempos y comparación de conteos con Persona 1.
- A12: contribución de Persona 2 a la documentación y verificación del hito `v1-batch`; su publicación definitiva es grupal.

## Consideraciones de integración

Los resúmenes históricos y Curated son insumos de las capas NoSQL, Dashboard, Machine Learning y Recomendador. En el futuro entrenamiento, debe usarse el monto original y ajustar la imputación únicamente con los datos de entrenamiento para evitar fuga de información. Las métricas y patrones son sintéticos y no representan estadísticas oficiales de movilidad, recaudación o riesgo vial de Quito.

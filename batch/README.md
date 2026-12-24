# Procesamiento por lotes de multas vehiculares en Quito

**Persona 2 — Anthony | Correcciones S10 e integración S12**

Este módulo consume el histórico corregido por Persona 1 (contrato 2.0.0), aplica un ETL con PySpark y entrega las capas Quarantine/Curated y resúmenes que consumirá MongoDB. No genera datos ni modifica Raw o Streaming.

## 1. Ejecutar

1. Colab: abrir `02_Procesamiento_Batch.ipynb` en CPU. Local: ejecutar desde la raíz del repositorio, con Java 17+ y PySpark 4.0.5.
2. Ejecutar con `MODO = "muestra"`. En Colab, los archivos de dataset se descargan de la revisión publicada de Vale si no existen; en local, usar los archivos del repo. El notebook verifica sus huellas, el esquema y los conteos.
3. Validar las salidas de prueba y la conciliación. Los datos demo llevan el sufijo `_demo_muestra` y estado `demo`; se guardan en `data/pruebas_batch/` y no se integran como definitivos.
4. Reiniciar el entorno de Colab. Cambiar a `MODO = "completo"` y usar el directorio Parquet de Vale (8 partes), en `data/raw/multas_batch.parquet/` para local o en Drive. En Colab, `RUTA_DRIVE = ""` usa la ruta del manifiesto; si la carpeta compartida está en otra ubicación, ajustar la ruta exacta.
5. Ejecutar todas las fases. Si ya existe una salida, moverla a un respaldo versionado antes de reejecutar; el notebook no sobreescribe Parquet previo.
6. Al terminar se generan métricas, manifiesto, plan físico y tres CSV pequeños. Para descargar las evidencias y compartir resultados por Drive, activar las dos opciones de la última fase. La corrida completa debe tener estado `oficial` y la versión exacta del manifiesto fuente.

## 2. Fases del ETL

- Verificar la versión, esquema y conteo de entrada contra el manifiesto del dataset. Se comprueban las huellas SHA-256 de la muestra o de todas las partes del histórico.
- Eliminar únicamente copias exactas; comprobar que no existen IDs contradictorios. Reutilizar y liberar DataFrames materializados.
- Recalcular IQR solo sobre velocidades de movimiento positivas y finitas, con y sin ruido radar. IQR es diagnóstico, no un filtro automático.
- Validar lecturas inválidas antes de comprobar la combinación tipo/velocidad. Registrar motivos de cuarentena y validar los restantes campos contra el contrato. Las multas anuladas sin monto se descartan solo una vez, después de cuarentena.
- Imputar por la mediana en filas elegibles. Mantener `valor_multa_usd_original` y `es_imputado`. Los montos imputados no se contabilizan como dinero observado.
- Escribir Curated por `sector_vial`. Generar y persistir cada resumen una sola vez, leer los artefactos resultantes y comprobar los totales. El promedio de velocidad excluye estacionamiento.
- Verificar el plan físico con `explain("formatted")`: partition pruning, pushdown, Exchange cuando aparezca. Comprobar equivalencia DataFrame y SQL; no interpretar los tiempos como benchmark controlado.
- Conciliar filas: Raw = duplicados + cuarentena + descartes + Curated. Validar persistencia, dominios, unicidad y versiones.

## 3. Entrega a MongoDB

| Salida oficial | Clave de integración |
|---|---|
| `data/curated/multas_limpias.parquet/` | id_multa (particionado por sector) |
| `data/quarantine/batch/multas_cuarentena.parquet/` | id_multa |
| `data/curated/resumenes/por_corredor/` | version_dataset, sector_vial |
| `data/curated/resumenes/por_hora/` | version_dataset, hora |
| `data/curated/resumenes/por_tipo/` | version_dataset, tipo_infraccion |
| `data/curated/resumenes/diario_corredor_hora_tipo/` | version_dataset, fecha, sector_vial, hora, tipo_infraccion |

Los cuatro resúmenes tienen `version_dataset`, `estado_ejecucion`, `n_multas`, `n_pagadas`, `n_pagadas_monto_conocido`, `n_pagadas_monto_desconocido`, `recaudacion_observada_usd` (decimal), `n_multas_movimiento`, `velocidad_media_movimiento_kmh` (nulo para grupos sin movimiento) y `n_montos_imputados`. Fecha y hora se calculan en America/Guayaquil. MongoDB debe usar el mapeo sector_vial → sector y tipo_infraccion → tipo si requiere sus nombres cortos.

Equivalencias con la versión anterior:
| Anterior | Actual |
|---|---|
| total_multas | n_multas |
| multas_pagadas | n_pagadas |
| pagadas_valor_conocido | n_pagadas_monto_conocido |
| pagadas_valor_desconocido | n_pagadas_monto_desconocido |
| recaudacion_usd | recaudacion_observada_usd |
| velocidad_media_kmh | velocidad_media_movimiento_kmh (población corregida) |
| multas_valor_imputado | n_montos_imputados |
| valor_multa_imputado (Curated) | es_imputado |

Compartir el directorio completo de las capas y resúmenes por Drive, bajo `BigData_Multas_Quito/02_Resultados_Batch/<version_dataset>/`, junto a `manifiesto_batch.json` y evidencias. No subir los Parquet masivos a GitHub.

## 4. Evidencias y estado

El procesamiento Batch se ejecutó exitosamente en Google Colab
con PySpark 4.0.5, utilizando el histórico oficial de la Persona 1.

- Versión del dataset: `multas_quito_v2_20261222T144125Z`.
- Versión del contrato de datos: `2.0.0`.
- Fecha de ejecución: 24/12/2026.
- Estado de ejecución: oficial.
- Tiempo total registrado: 512,01 segundos.

### Resultados del procesamiento completo

| Indicador | Resultado |
|---|---:|
| Registros Raw | 5.005.000 |
| Identificadores únicos en Raw | 5.000.000 |
| Duplicados eliminados | 5.000 |
| Registros en cuarentena | 49.960 |
| Anuladas sin monto descartadas | 12.308 |
| Registros Curated | 4.937.732 |
| Montos imputados | 235.458 |
| Mediana de imputación | 252,90 USD |
| Montos nulos en Curated | 0 |
| Velocidades inválidas en Curated | 0 |
| Recaudación observada | 565.864.759,61 USD |

La conciliación de registros se verificó correctamente:

5.005.000 = 5.000 + 49.960 + 12.308 + 4.937.732

### Resúmenes históricos

| Resumen | Registros |
|---|---:|
| Por corredor vial | 6 |
| Por hora | 24 |
| Por tipo de infracción | 4 |
| Diario por corredor, hora y tipo | 192.228 |

Los cuatro resúmenes mantienen claves únicas y totales
consistentes con la capa Curated.

### Validaciones y optimización

- Escritura particionada por seis corredores viales.
- Generación de 48 archivos Parquet en Curated.
- Verificación de PartitionFilters, PushedFilters y Exchange.
- Equivalencia de resultados entre SparkSQL y la API DataFrame.
- Verificación de unicidad, conciliación y ausencia de
  velocidades inválidas y montos nulos en Curated.
- Conservación del monto original y la marca de imputación.

Todas las validaciones internas del procesamiento Batch
fueron superadas.

### Archivos de evidencia

Disponibles en la carpeta `batch/evidencias/`:

- `metricas_batch.json`
- `manifiesto_batch.json`
- `plan_fisico.txt`
- `resumen_por_corredor.csv`
- `resumen_por_hora.csv`
- `resumen_por_tipo.csv`

Los resultados Parquet se encuentran respaldados en Google Drive,
dentro de `BigData_Multas_Quito/02_Resultados_Batch/`, bajo
la versión oficial del dataset, para su integración con MongoDB.

La prueba independiente de los umbrales del contrato se encuentra
en `tests/comunes/test_umbrales_velocidad.py` y debe ejecutarse
por separado.

La prueba independiente de los umbrales del contrato fue
ejecutada correctamente en un entorno local con PySpark.
Se superaron los 11 casos de prueba (11/11 PASS).

Los datos son sintéticos; las cifras obtenidas no representan
estadísticas reales del Distrito Metropolitano de Quito.

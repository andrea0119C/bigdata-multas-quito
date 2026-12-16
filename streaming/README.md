# Semana 11 — Procesamiento en tiempo real de multas vehiculares de Quito

## Objetivo
Adaptar el laboratorio de Structured Streaming a los fotorradares simulados de Quito. El módulo reutiliza los ocho atributos y el algoritmo SHA-256 truncado a 16 caracteres del dataset original. No necesita descargar los cinco millones de registros para operar: el histórico usa IDs 1–5.000.000 y los nuevos eventos comienzan desde 5.000.001 en una ejecución independiente.

## Arquitectura
```text
simulador_radares.py (JSON Lines, archivo completo cada 2 s)
                    |
             Spark readStream + schema_multas.json
                    |
           clasificación de calidad
           /        |             \
 cuarentena      alertas        agregaciones
 >250/error      >110 km/h      por corredor / 10 s
 append          append         append + watermark 10 s
 Parquet         Parquet        Parquet
 checkpoint      checkpoint     checkpoint
```

No se confunde una multa pagada con una alerta de velocidad. Las alertas no dependen del pago y una lectura de 250 km/h es válida para el flujo de alertas conforme a la regla del proyecto; toda lectura >250 km/h se rechaza como error de radar. Los casos entre 141 y 250 se tratan como lecturas físicamente posibles, aunque no sean valores normales generados.

## Adaptación del laboratorio de clase
Se conservaron las fases 0–5 y las funciones utilizadas por el docente:
- `SparkSession.builder`, `StructType` explícito (los ocho atributos del equipo) y diagnóstico de entorno.
- `threading.Event`, `threading.Thread(..., daemon=True)`, productor con semilla fija, `json.dumps`, `os.rename`, `time.sleep(2)`.
- `readStream.schema().option("maxFilesPerTrigger", 2).json()`, `filter`, `withColumn`, `F.when`, `withWatermark`, `F.window`, `groupBy`, `F.count`, `F.sum`, `F.avg` y `F.round`.
- `writeStream.format("parquet").outputMode("append")`, checkpoint y trigger de 3 segundos.
- Vista en vivo independiente con `format("memory").queryName("resumen_ventanas").outputMode("complete")`, cuatro ciclos cada 5 s, `lastProgress`, `numInputRows`, `batchDuration`, `spark.sql(...).show()`.
- Auditoría con `spark.read.parquet`, `count`, `groupBy().count().show()`, `show()`, `os.listdir` y `spark.stop()`.

Se mantiene **además** una consulta de ventanas persistentes en append porque el modo complete de la vista de clase no elimina el estado de ventanas antiguas por watermark. La vista en memoria está limitada a la demostración de cuatro ciclos y no se recupera por checkpoint; las tres consultas durables sí se recuperan. No se borran checkpoints en una recuperación y se aguarda al productor completo antes de detener los flujos.

## Archivos
- `03_Procesamiento_Streaming.ipynb`: notebook autónomo para Google Colab.
- `simulador_radares.py`: generador reproducible, productor en segundo plano y escritura atómica.
- `procesamiento_streaming.py`: consumo, calidad, alertas, ventanas, métricas y recuperación.
- `../docker-compose.yml`: ejecución contenedorizada, Spark 4.0.5.
- `evidencias/<run>/`: resultados reales generados por cada ejecución.

## Actividades A13–A24
| Código | Implementación / evidencia |
|---|---|
| A13–A14 | Productor con threading: 12 lotes × 500 eventos, pausa de 2 s entre archivos completos. |
| A15 | Structured Streaming, esquema explícito del dataset compartido. |
| A16 | Alertas para velocidad estrictamente >110 km/h, sin pagar/impugnar como requisito. |
| A17 | Cuarentena con motivo: >250 km/h, fecha o sector inválidos, otros campos indispensables. |
| A18–A19 | Ventanas tumbling de 10 s por sector con watermark de 10 s; cuenta de eventos y alertas, velocidad promedio. |
| A20–A21 | Tres checkpoints exclusivos y salidas Parquet en append. |
| A22 | Docker Compose en raíz, volúmenes persistentes. |
| A23 | Notebook para Colab y comandos Docker local; ejecutar ambos para evidencias. |
| A24 | Comparar IDs esperados y reales; probar caso tardío, reinicio, métricas de progreso y latencia. |

## Ejecutar en Google Colab

1. Abrir el notebook y seleccionar entorno CPU.
2. Ejecutar todas sus celdas en orden; por defecto genera 6.000 eventos principales, más **dos eventos adicionales de control**.
3. Descargar ZIP de evidencias generado por el notebook. Extraerlo dentro de `streaming/evidencias/colab-clase/` del repositorio.
4. Capturar consola de productor, alertas, ventanas, recuperación y métricas. Guardar el notebook ejecutado (no subir salidas grandes de Parquet).
5. En Colab se conservan checkpoints durante la sesión; para conservarlos entre sesiones, copiar la carpeta de ejecución y sus checkpoints juntos a Drive solo con las consultas detenidas. Restaurarlos a las mismas rutas cuando se reanude.

## Ejecutar en Windows (Docker Desktop activo)

Desde la raíz del repositorio, en PowerShell:

```powershell
docker compose up
```

En otra terminal, opcionalmente verificar los contenedores y las salidas:

```powershell
docker compose ps -a
Get-ChildItem data/streaming/docker-demo
Get-ChildItem checkpoints/docker-demo
Get-Content streaming/evidencias/docker-demo/metricas_streaming.json
```

La demostración termina sola cuando completa pruebas y recupera las tres consultas. Para recuperar una consulta usando los mismos archivos/checkpoints persistentes:

```powershell
docker compose run --rm streaming --master local[2] /project/streaming/procesamiento_streaming.py --root /project --run docker-demo --recover-only
```

Para una nueva demostración independiente, usar otro `--run` (por ejemplo `docker-demo-2`); no borrar checkpoints para simular recuperación. Docker usa Spark local[2] dentro de un contenedor, no un clúster multinodo. No requiere Kafka ni MongoDB para el hito S11.

## Validación funcional
- 105 y 110 km/h → válidas, sin alerta.
- 135 km/h → alerta.
- 280 km/h → cuarentena, sin alerta.
- Sector desconocido y fecha nula → cuarentena.
- 12 lotes principales suman 6.000 eventos. El pulso de control se emite después de que hayan transcurrido 21 s desde el último evento principal; esto hace avanzar el watermark para cerrar todas sus ventanas.
- Se añade un evento tardío (60 s antes del primer lote), que debe ser descartado de las agregaciones por watermark, pero **sí genera alerta** en la consulta independiente.
- Se detienen y reinician las mismas consultas con los checkpoints intactos y se comparan los resultados completos antes/después: no se deben duplicar alertas ni ventanas.

La latencia evento–commit se aproxima usando el tiempo de modificación del manifiesto de salida `_spark_metadata`; no es el mismo indicador que `batchDuration` ni una medición de red end-to-end. Se excluyen los dos eventos artificiales de control de la latencia.

## Rutas e integración S12
Para cada ejecución, el directorio base es `data/streaming/<run>/`.
- `inbox/`: JSON de entrada.
- `alertas.parquet/`: alertas + `alerta_procesada_en`.
- `cuarentena.parquet/`: eventos rechazados y `motivo_cuarentena`.
- `ventanas.parquet/`: inicio/fin de ventana, corredor, `n_eventos`, `n_alertas`, `velocidad_promedio_kmh`.
- `checkpoints/<run>/<consulta>/`: estado y offsets recuperables.
- `streaming/evidencias/<run>/`: métricas, progreso, muestras CSV, JSON.

Cada ejecución aislada empieza con el mismo rango de IDs reproducible; al integrar S12 utilizar una **única ejecución oficial** para evitar mezclar demostraciones que comparten identificadores. Para una generación continua futura, se requiere un asignador persistente global de IDs.

No subir a GitHub Parquet de salida, checkpoints completos ni datos temporales. Subir el notebook ejecutado, scripts, Docker Compose y evidencias pequeñas. Los datos simulados no representan estadísticas reales del DMQ.

## Entrega
Tras validar ambos entornos, integrar a `main`, realizar commits individuales y publicar la etiqueta `v2-streaming`. No publicar el tag antes de completar todas las evidencias.

## Validación local realizada con las funciones del laboratorio
Entorno Linux con PySpark 4.0.5 y Spark local[2]. Evidencias en `evidencias/validacion_clase/`.

| Indicador | Resultado medido |
|---|---:|
| Eventos principales | 6.000 |
| Eventos de control | 2 |
| Alertas esperadas / persistidas | 1.569 / 1.569 |
| Cuarentena esperada / persistida | 75 / 75 |
| Errores de radar | 73 |
| Sectores inválidos | 1 |
| Fechas inválidas | 1 |
| Ventanas cerradas | 18 |
| Eventos principales válidos en ventanas cerradas | 5.925 |
| Evento tardío descartado de ventanas | 1 |
| Ciclos de monitoreo SQL | 4 |
| Duración media de micro-lote observada | 562,25 ms |
| Latencia media evento–commit aproximada | 2,006 s |
| Latencia máxima evento–commit aproximada | 3,306 s |
| Reinicio con los mismos checkpoints | Sin duplicados |

La duración del micro-lote y la latencia evento–commit son magnitudes diferentes. Las fechas, ventanas y tiempos pueden variar en otras ejecuciones. El notebook fue revisado sintácticamente, y sus funciones de procesamiento coinciden con los scripts probados. 

## Comparación de resultados: Google Colab y Docker local

Se ejecutó el pipeline de Structured Streaming en ambos entornos utilizando PySpark 4.0.5, con 12 lotes de 500 eventos, un intervalo de generación de 2 segundos y un trigger de 3 segundos.

| Indicador | Google Colab | Docker local |
|---|---:|---:|
| Eventos totales | 6002 | 6002 |
| Alertas esperadas | 1569 | 1569 |
| Alertas persistidas | 1569 | 1569 |
| Registros en cuarentena | 75 | 75 |
| Ventanas cerradas | 18 | 18 |
| Eventos válidos en ventanas | 5925 | 5925 |
| Eventos tardíos descartados de ventanas | 1 | 1 |
| Reinicio sin duplicados | Correcto | Correcto |
| Tiempo de observación (s) | 71.194 | 97.315 |
| Duración promedio del micro-lote (ms) | 9364 | 9317 |
| Latencia promedio evento–commit (s) | 12.402 | 26.005 |
| Latencia máxima evento–commit (s) | 16.599 | 33.190 |

### Análisis de resultados

Los resultados demuestran que el procesamiento fue consistente en ambos entornos. Se persistieron las 1569 alertas esperadas y se enviaron 75 registros a cuarentena, correspondientes a 73 errores de radar, un sector inválido y una fecha inválida. El watermark descartó un evento tardío de las ventanas, mientras que el flujo independiente de alertas conservó dicho evento. La recuperación mediante checkpoints no generó duplicados.

En cuanto al rendimiento, Google Colab presentó una menor latencia promedio evento–commit que Docker local. Ambos entornos registraron una duración promedio del micro-lote superior al intervalo del trigger, lo que indica retrasos en el procesamiento. Estas diferencias pueden relacionarse con los recursos disponibles, la carga del entorno y las operaciones de almacenamiento, aunque no se realizaron pruebas aisladas para determinar su causa exacta.

### Evidencias de ejecución

- [Métricas de Google Colab](evidencias/colab_clase/metricas_streaming.json)
- [Métricas de Docker local](evidencias/docker-demo/metricas_streaming.json)

### Conclusión

Se implementó satisfactoriamente un pipeline de procesamiento en tiempo real mediante Spark Structured Streaming. La solución permite detectar excesos de velocidad, separar registros inválidos, generar estadísticas mediante ventanas temporales y recuperar las consultas mediante checkpoints. Las alertas persistidas en Parquet quedan disponibles para su posterior integración con MongoDB en la semana 12.
# Proyecto integrador — Procesamiento en tiempo real de multas vehiculares en Quito (DMQ)

**Asignatura:** Fundamentos de Big Data (IDSD413) — Escuela Politécnica Nacional  
**Docente:** Ing. David Esteban Galarza García  
**Etapa:** Procesamiento en tiempo real · Semana 12

## 1. Objetivo

Procesar eventos de tránsito sintéticos mediante Apache Spark Structured Streaming, simular doce fotorradares distribuidos en seis sectores viales, conservar sus históricos acumulativos, detectar excesos de velocidad, aislar registros inválidos y generar indicadores por sector y ventana temporal.

El módulo usa el contrato común de datos 2.0.0 y el esquema histórico del proyecto. Los parámetros y valores monetarios de las multas son sintéticos: no representan estadísticas ni límites legales reales.

## 2. Arquitectura

```mermaid
flowchart LR
    P["Productor: 12 fotorradares"] --> H["JSON Lines históricos por radar"]
    P --> I["Inbox: lotes JSON inmutables"]
    I --> S["Spark Structured Streaming"]
    S --> A["Alertas Parquet"]
    S --> C["Cuarentena Parquet"]
    S --> V["Ventanas Parquet"]
    S <--> K["Checkpoints"]
```

El almacenamiento de los históricos y del inbox se realiza en el volumen persistente `json_inbox`. Docker Compose define los siguientes servicios:

| Servicio | Imagen | Responsabilidad |
|---|---|---|
| `json-storage` | BusyBox 1.37 | Inicialización e inspección del volumen persistente. |
| `productor` | Python 3.12 | Generación de lotes y acumulación de eventos por radar. |
| `streaming` | Spark 4.0.5 con Python | Lectura de lotes, validación y escritura de resultados. |

El productor monta el almacenamiento con escritura y el consumidor lo monta en modo de solo lectura. Spark se ejecuta con `local[2]` dentro del contenedor; se trata de servicios separados, no de un clúster Spark multinodo.

## 3. Generación y contrato de eventos

| Sector vial | Radares | Eventos por sector y ciclo |
|---|---|---:|
| Simón Bolívar | R01, R02 | 1.000 |
| Ruta Viva | R03, R04 | 1.000 |
| Mariscal Sucre | R05, R06 | 1.000 |
| Guayasamín | R07, R08 | 1.000 |
| 10 de Agosto | R09, R10 | 1.000 |
| Maldonado | R11, R12 | 1.000 |
| **Total** | **12 radares** | **6.000** |

Cada radar genera 500 eventos por ciclo. Los eventos se representan mediante ocho atributos históricos y los campos adicionales `id_radar` y `run_id`. La fecha se registra en UTC y la presentación de Spark emplea la zona America/Guayaquil. La placa se representa mediante SHA-256 truncado de un identificador sintético.

| Categoría | Rango simulado de velocidad (km/h) | Probabilidad de generación |
|---|---:|---:|
| Normal | 30–110 | 74 % |
| Exceso de velocidad | 110,01–140 | 25 % |
| Error de radar | 251–350 | 1 % |

El intervalo admisible definido en el contrato permite lecturas normales entre 0 y 110 km/h, y excesos válidos mayores que 110 hasta 250 km/h. Las velocidades negativas, nulas, no finitas o superiores a 250 se rechazan, además de otros incumplimientos del esquema y del contrato. Las probabilidades de generación no imponen proporciones exactas a cada corrida.

### 3.1. Históricos acumulativos e inbox

```text
/storage/
├── historico_radares/
│   ├── simon_bolivar/radar_01.json
│   ├── simon_bolivar/radar_02.json
│   └── ...                         # 12 históricos en total
├── inbox/<run_id>/lote_*.json
└── state/
```

Cada histórico contiene JSON Lines: un objeto JSON por línea. Los nuevos eventos se agregan al final sin sobrescribir los anteriores. Paralelamente, se publica un lote inmutable por radar y ciclo en el inbox mediante escritura temporal y renombrado atómico. Ambos almacenamientos representan los mismos eventos e identificadores.

Spark consume solo los lotes inmutables, no los históricos en crecimiento. La asignación global de IDs persiste en el volumen, evita reutilizaciones dentro de ese almacenamiento y admite huecos ante fallos. Si se interrumpe una escritura del histórico, el productor reconcilia el sufijo faltante con los lotes publicados.

## 4. Procesamiento con Spark Structured Streaming

Las consultas aplican el esquema explícito y las reglas del contrato:

- **Normales:** registros válidos sin exceso de velocidad.
- **Alertas:** excesos válidos con importe simulado y estado Pendiente.
- **Cuarentena:** registros que incumplen las reglas, conservando el motivo.
- **Ventanas:** agregaciones por sector y ejecución, con ventanas fijas de 10 segundos y watermark de 10 segundos.

Las tres salidas se escriben en Parquet en modo append y cada consulta conserva su checkpoint. El trigger se configura a 3 segundos. Su intervalo es un objetivo de planificación, no una garantía de latencia. Cuando el procesamiento dura más de ese intervalo, Spark puede ejecutar los micro-lotes con retraso.

El watermark permite delimitar el estado de las agregaciones temporales. Los eventos válidos pertenecientes a ventanas todavía abiertas no constituyen registros perdidos. No se fuerzan cierres artificiales de ventanas en la ejecución oficial.

## 5. Organización del código

| Archivo | Función |
|---|---|
| `contrato_streaming.py` | Carga del esquema y contrato, validación de identificadores y referencia independiente de reglas. |
| `simulador_radares.py` | Generación, publicación de lotes y conservación de históricos. |
| `procesamiento_streaming.py` | Ingesta, validaciones, consultas, persistencia y auditoría. |
| `03_Procesamiento_Streaming.ipynb` | Ejecución reproducible y demostración académica. |
| `../tests/semana12/` | Pruebas del productor, clasificación y comportamiento temporal. |

## 6. Ejecución en Docker Desktop

Requisitos: Git, Docker Desktop y Docker Compose. Ejecutar los comandos desde la raíz del repositorio en PowerShell.

### 6.1. Demostración de acumulación

Utilizar un proyecto Compose y un identificador nuevos si se desea repetir la prueba desde cero. Los conteos indicados corresponden a un volumen sin históricos previos. El valor `CICLOS` representa el objetivo acumulado.

```powershell
$env:RUN_ID = "s12-demo"
$env:CICLOS = "1"
$env:ESTADO = "demo"
docker compose up -d json-storage
docker compose up -d streaming
docker compose run --rm productor
docker compose logs -f streaming
docker compose ps -a
```

Una vez finalizado el consumidor con código 0, comprobar los 12 históricos de 500 líneas:

```powershell
docker compose exec json-storage sh -c 'find /storage/historico_radares -name "*.json" -exec wc -l {} \;'
```

Ampliar la ejecución al segundo ciclo:

```powershell
$env:CICLOS = "2"
docker compose up -d streaming
docker compose run --rm productor
docker compose logs -f streaming
docker compose exec json-storage sh -c 'find /storage/historico_radares -name "*.json" -exec wc -l {} \;'
Get-Content streaming/evidencias/s12-demo/metricas_streaming.json
```

Se esperan 1.000 líneas en cada uno de los mismos doce históricos, 24 lotes y 12.000 eventos. Reiniciar el consumidor sin publicar nuevos lotes verifica la recuperación de los checkpoints.

### 6.2. Ejecución oficial

Para aislar el volumen de la prueba, la corrida oficial utiliza un proyecto Compose independiente. Su objetivo es de 12 ciclos, 144 lotes y 72.000 eventos.

```powershell
$env:RUN_ID = "s12-oficial"
$env:CICLOS = "12"
$env:ESTADO = "oficial"
docker compose -p multas-s12-oficial up -d json-storage
docker compose -p multas-s12-oficial up -d streaming
docker compose -p multas-s12-oficial run --rm productor
docker compose -p multas-s12-oficial logs -f streaming
docker compose -p multas-s12-oficial ps -a
Get-Content streaming/evidencias/s12-oficial/metricas_streaming.json
docker compose -p multas-s12-oficial exec json-storage sh -c 'find /storage/historico_radares -name "*.json" -exec wc -l {} \;'
```

Conservar el volumen, las salidas y los checkpoints para continuar o recuperar una ejecución. No utilizar `docker compose down -v` si se desea preservar sus históricos. No reutilizar un identificador de ejecución con un volumen diferente.

## 7. Ejecución en Google Colab

[Abrir notebook en Colab](https://colab.research.google.com/github/andrea0119C/bigdata-multas-quito/blob/main/streaming/03_Procesamiento_Streaming.ipynb).

El notebook instala PySpark 4.0.5 cuando es necesario y obtiene los módulos desde GitHub. Registra la revisión del repositorio, valida el contrato, genera dos ciclos, muestra eventos y resultados, inspecciona Parquet y checkpoints con Spark, comprueba la recuperación sin duplicados y exporta evidencias livianas. No requiere subir manualmente un ZIP de código si el repositorio es accesible.

El entorno de Colab realiza la prueba funcional mediante procesos sucesivos; Docker permite demostrar la separación de servicios y su ejecución concurrente. Las pruebas no reemplazan la corrida oficial.

## 8. Resultados experimentales — 24 de diciembre de 2026

Las métricas se obtuvieron de las ejecuciones independientes `s12-demo`, `colab-s12-demo` y `s12-oficial`.

| Indicador | Docker demo (2 ciclos) | Colab demo (2 ciclos) | Docker oficial (12 ciclos) |
|---|---:|---:|---:|
| Fotorradares | 12 | 12 | 12 |
| Eventos por radar acumulados | 1.000 | 1.000 | 6.000 |
| Archivos inmutables del inbox | 24 | 24 | 144 |
| Eventos generados | 12.000 | 12.000 | **72.000** |
| Normales válidos | 8.963 | 8.868 | 53.233 |
| Alertas persistidas | 2.923 | 3.009 | **18.088** |
| Cuarentena persistida | 114 | 123 | 679 |
| Eventos válidos | 11.886 | 11.877 | 71.321 |
| Ventanas cerradas | 6 | 6 | 6 |
| Eventos en ventanas cerradas | 5.937 | 5.938 | 29.735 |
| Válidos aún no incluidos en ventanas cerradas | 5.949 | 5.939 | 41.586 |
| Validaciones de la ejecución | Superadas | Superadas | Superadas |

En la corrida oficial, 53.233 normales + 18.088 alertas + 679 registros en cuarentena = 72.000 eventos. Se verificaron directamente los doce históricos de 6.000 líneas cada uno. Las cantidades esperadas y persistidas de alertas y cuarentena coinciden exactamente.

En Colab, 8.868 + 3.009 + 123 = 12.000. Se verificaron 24 lotes y los 12 históricos de 1.000 eventos por radar. Las distintas cantidades de alertas y errores en las pruebas no indican una inconsistencia: corresponden a ejecuciones sintéticas independientes.

| Indicador de sesión | Colab, segundo ciclo | Docker, ejecución oficial |
|---|---:|---:|
| Duración media de micro-lote (ms) | 10.197 | 10.633 |
| Tiempo de sesión (s) | 24,32 | 63,324 |
| Tardíos descartados de ventanas en la sesión | 0 | 0 |

Los tiempos describen las sesiones respectivas; no son una comparación controlada de rendimiento ni una medición de latencia extremo a extremo.

## 9. Validaciones y evidencias

- Acumulación y homogeneidad de los JSON de cada radar.
- Identificadores únicos dentro de cada corrida.
- Conciliación de eventos normales, alertas y cuarentena.
- Comparación de los registros esperados frente a las salidas Parquet.
- Reinicio sin duplicados utilizando los mismos checkpoints.
- Pruebas locales independientes de clasificación (16/16 casos en la prueba aislada) y de evento tardío.

Las evidencias se conservan en:

| Carpeta | Ejecución |
|---|---|
| `evidencias/s12-demo/` | Demostración Docker de dos ciclos. |
| `evidencias/s12-oficial/` | Corrida oficial Docker de 72.000 eventos. |
| `evidencias/colab-s12-demo/` | Prueba de Colab, métricas por sesión y reinicio. |
| `evidencias/s12_validacion_local/` | Pruebas locales independientes. |
| `evidencias/colab_clase/`, `docker-demo/`, `validacion_clase/` | Evidencias históricas de la semana 11. |

Para ejecutar las pruebas desde la raíz del repositorio (con Python, Java y PySpark compatibles):

```powershell
python tests/semana12/test_productor_s12.py
python tests/comunes/test_umbrales_velocidad.py
spark-submit --master local[2] tests/semana12/test_spark_s12.py
```

## 10. Salidas e integración

```text
data/streaming/<run_id>/
├── alertas.parquet/
├── cuarentena.parquet/
└── ventanas.parquet/
streaming/evidencias/<run_id>/
├── metricas_streaming.json
├── manifiesto_streaming.json
├── progreso_consultas.json
└── muestras y agregaciones CSV
```

- Alertas: ocho atributos históricos, identificador de radar, ejecución y marca de procesamiento. Clave lógica: `(run_id, id_multa)`.
- Cuarentena: motivo de rechazo y trazabilidad; no se incorpora a la colección de alertas válidas.
- Ventanas: identificador de ejecución, sector, inicio, fin, conteos de eventos y alertas y velocidad promedio. Clave lógica: `(run_id, sector_vial, ventana_inicio, ventana_fin)`.

Los Parquet completos de la corrida oficial se conservan en una carpeta de almacenamiento compartido independiente del repositorio Git. Los CSV son muestras de auditoría y no sustituyen las salidas completas. Al trasladar los Parquet a una ruta distinta, se pueden leer los archivos `part-*.parquet` explícitamente para no depender de rutas absolutas registradas en los metadatos internos de Spark.

Git conserva el código, la documentación y las evidencias pequeñas. Los volúmenes, datos generados, checkpoints y credenciales no se versionan. La integración con MongoDB consume las salidas de esta capa y es una etapa posterior.

## 11. Conclusión

El módulo demuestra la generación de eventos por fotorradar, el almacenamiento continuo de JSON, la clasificación mediante Spark Structured Streaming, la materialización de alertas y cuarentena y la recuperación mediante checkpoints. La ejecución oficial acredita 72.000 eventos simulados conciliados, mientras que la prueba adicional de Colab acredita la reproducibilidad del flujo sobre 12.000 eventos.

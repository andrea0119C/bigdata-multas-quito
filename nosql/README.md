# Capa Serving NoSQL de multas vehiculares en Quito

**Persona 4 — Paula Granda | Semana 12 — Integración NoSQL con Redis**  
**Asignatura:** Fundamentos de Big Data (IDSD413) — Escuela Politécnica Nacional

Este módulo consume las salidas oficiales de procesamiento Batch y Streaming del proyecto, correspondientes al contrato de datos `2.0.0`, y las organiza en Redis para consultas de negocio y consumo posterior por otros componentes. Por indicación del docente, se adapta el laboratorio de MongoDB a Redis. No se generan nuevos datos, no se modifica el ETL original ni se vuelven a ejecutar las etapas de los compañeros.

Los datos son sintéticos; las cifras obtenidas no representan estadísticas reales de multas del Distrito Metropolitano de Quito.

## 1. Arquitectura y alcance

```mermaid
flowchart LR
    B["Apache Spark Batch"] --> C["Curated y 4 resúmenes Parquet"]
    S["Spark Structured Streaming"] --> A["Alertas y ventanas Parquet"]
    C --> N["Notebook PySpark"]
    A --> N
    N --> R[("Redis 7.4.2")]
    R --> Q["Consultas de negocio"]
    R --> V["Consumo posterior por otros módulos"]
    R --> P["AOF + volumen redis_data"]
```

Spark realiza las agregaciones y validaciones sobre los archivos Parquet existentes. Python utiliza `redis-py` para cargar hashes e índices mediante pipelines. Redis funciona como capa Serving, no como reemplazo de Raw, Curated ni de los checkpoints de Streaming. Esta implementación carga resultados ya materializados; no es un consumidor continuo de streaming ni un clúster distribuido de Redis.

Docker Compose conserva los servicios del proyecto y añade Redis con autenticación, puerto local, comprobación de salud, persistencia AOF (`appendfsync everysec`) y volumen `redis_data` montado en `/data`.

## 2. Entradas y organización del código

Versión oficial del histórico: `multas_quito_v2_20261222T144125Z`. Ejecución de Streaming: `s12-oficial`.

| Entrada oficial | Partes Parquet | Contenido |
|---|---:|---|
| `curated/multas_limpias.parquet/` | 48 | 4.937.732 multas, particionadas por sector vial |
| `curated/resumenes/por_corredor/` | 1 | Perfil histórico por corredor |
| `curated/resumenes/por_hora/` | 1 | Resumen por hora |
| `curated/resumenes/por_tipo/` | 1 | Resumen por infracción |
| `curated/resumenes/diario_corredor_hora_tipo/` | 3 | Resumen diario multidimensional |
| `Resultados_Streaming_S12/resultados/alertas.parquet/` | 10 | Alertas oficiales |
| `Resultados_Streaming_S12/resultados/ventanas.parquet/` | 7 | Ventanas cerradas |

Los archivos Parquet se descargan del [Drive compartido del grupo](https://drive.google.com/drive/folders/1ABCoJ9SIpMOCohDoyEsdYWnTN9B0nQxW) y se extraen fuera del repositorio. La ruta utilizada en la prueba local fue `C:/Datos_BigData`:

```text
C:/Datos_BigData/
├── curated/
│   ├── multas_limpias.parquet/
│   └── resumenes/
│       ├── por_corredor/
│       ├── por_hora/
│       ├── por_tipo/
│       └── diario_corredor_hora_tipo/
└── Resultados_Streaming_S12/
    └── resultados/
        ├── alertas.parquet/
        └── ventanas.parquet/
```

Conservar las subcarpetas `_spark_metadata` de ambas salidas de Streaming: el notebook lee los archivos confirmados por los registros de commit de Spark y verifica sus tamaños. Los manifiestos, métricas y contrato de datos se consumen directamente de `../batch/evidencias/`, `../streaming/evidencias/s12-oficial/` y `../dataset/contrato_datos.json`.

| Archivo | Responsabilidad |
|---|---|
| `S12_NoSQL_Redis_VizLote.ipynb` | Preparación, agregaciones, modelado, carga, consultas y pruebas de persistencia |
| `../docker-compose.yml` | Servicio Redis, autenticación, healthcheck y volumen |
| `evidencias/lab12/validacion.json` | Resultados de conciliación, doble carga y persistencia |
| `evidencias/lab12/` | Capturas de ejecución local |

## 3. Modelo de datos (A28–A30)

El prefijo de claves históricas es `multas_quito:lab12:batch:<version>:completo` (B) y el de Streaming es `multas_quito:lab12:stream:<run>` (S). Los componentes textuales se codifican en URL para conservar espacios y acentos sin ambigüedad. Cada registro utiliza una clave determinística.

| Registro lógico | Componentes de clave | Índices |
|---|---|---|
| Perfil del corredor | `B:resumen_corredores:<sector>` | Set de corredores; Sorted Set de ranking por recaudación observada |
| Matriz horaria | `B:matriz_horaria:<dia>:<hora>` | Set de grupos horarios |
| Resumen por hora | `B:por_hora:<hora>` | Set de registros |
| Resumen por tipo | `B:por_tipo:<tipo>` | Set de registros |
| Resumen diario | `B:diario_corredor_hora_tipo:<fecha>:<sector>:<hora>:<tipo>` | Set de registros |
| Alerta de velocidad | `S:alertas_velocidad:<id_multa>` | Sets de alertas, estado y radar; Sorted Set por sector-fecha |
| Ventana cerrada | `S:ventanas:<sector>:<inicio>:<fin>` | Set de ventanas |

- **Hash (`HSET`, `HGETALL`):** campos del perfil, alerta o resumen.
- **Embedding:** desgloses por tipo de infracción y estado de pago serializados como JSON dentro del Hash del corredor. No se requiere el módulo RedisJSON.
- **Referencing:** las alertas conservan el sector y radar como referencia lógica al catálogo y perfil correspondiente.
- **Set (`SADD`, `SMEMBERS`):** pertenencia de registros a conjuntos de consulta.
- **Sorted Set (`ZADD`, `ZRANGE`):** orden cronológico de alertas con timestamp UTC como puntuación; ranking histórico por recaudación observada.
- **Pipeline:** agrupa operaciones de escritura y lectura. Las escrituras transaccionales se realizan por lotes, no como una única transacción global.

Los importes monetarios se almacenan en centavos enteros para realizar conciliaciones exactas. La recaudación observada se diferencia del monto nominal y de los importes simulados de alertas pendientes. El día y hora históricos corresponden a America/Guayaquil; los índices temporales de Streaming utilizan UTC.

## 4. Ejecución local (Windows y VS Code)

Requisitos: Git, Docker Desktop con Compose, VS Code con extensiones Python y Jupyter, Java 21 (o 17 compatible con Spark 4.0.1) y Python. Se comprobó la implementación local con Java 21, Python 3.13.3, PySpark 4.0.1 y Redis 7.4.2.

Desde la raíz del repositorio, crear un archivo `.env` local, sin subirlo a GitHub. Configurar `REDIS_PASSWORD` con una contraseña propia; el puerto predeterminado es `6379`. Si es necesario, definir `JAVA_HOME` con la carpeta del JDK instalado. No usar la ruta personal de otro equipo.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install pyspark==4.0.1 redis==5.2.1 python-dotenv==1.0.1 pandas ipykernel pyarrow
docker compose up -d redis
docker compose ps redis
docker compose exec redis sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli ping'
```

Esperar el estado `healthy` y la respuesta `PONG`. En VS Code, abrir el notebook y seleccionar el kernel `.venv`. Ajustar `BASE_DATOS` a la ubicación de los archivos y, si existe una asignación local de `JAVA_HOME` en la celda inicial, cambiarla para el equipo actual. Mantener `PERMITIR_PARCIAL = False` para la entrega completa.

### Fases del notebook

1. **Fase 0 — Entorno:** verifica contrato, manifiestos, métricas, versión y número de partes Parquet; inicia Spark local.
2. **Fase 1 — Perfiles agregados:** lee Curated y los cuatro resúmenes, prepara los perfiles, desgloses y matriz horaria. En Windows, la función `leer_parquet` enumera archivos con Python y utiliza `basePath` en Spark para conservar las particiones de sector, evitando el error nativo `NativeIO$Windows.access0` al listar directorios mediante Hadoop.
3. **Fase 2 — Conexión:** valida Redis real con `PING` y lee las alertas y ventanas confirmadas de Streaming.
4. **Fase 3 — Modelamiento y carga:** crea hashes e índices; ejecuta dos cargas y exige iguales conteos, contenidos e índices.
5. **Fase 4 — Consultas y consistencia:** compara los resultados de Redis con agregaciones independientes de Spark. Genera `validacion.json`.
6. **Fase 5 — Evidencias:** documenta las pruebas, captura ejemplos de consulta y conserva la evidencia de persistencia.

### Prueba de persistencia

Tras ejecutar la celda de consultas, reiniciar solo Redis desde la terminal:

```powershell
docker compose restart redis
docker compose ps redis
docker compose exec redis sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli ping'
```

Esperar `healthy`. Sin reiniciar el kernel ni volver a ejecutar las celdas de carga, cambiar `CONFIRMO_REINICIO = True` y ejecutar únicamente la celda de persistencia. Debe aparecer `PASS: misma información después del reinicio, sin escritura`. Para futuras ejecuciones, volver a dejar la confirmación en `False` hasta realizar una nueva prueba real.

No ejecutar `docker compose down -v`, pues eliminaría el volumen persistente. AOF con sincronización cada segundo no garantiza ausencia de pérdida ante cualquier caída abrupta; la prueba realizada corresponde a un reinicio controlado.

## 5. Consultas de negocio (A31)

| Pregunta | Fuente y mecanismo |
|---|---|
| ¿Qué corredor concentra más multas históricas y recaudación observada? | Hashes de perfiles; ranking de recaudación |
| ¿En qué horas y tipos de infracción se concentran las multas? | Resúmenes por hora y tipo |
| ¿Cómo se distribuyen las multas por fecha, corredor, hora y tipo? | Resumen diario multidimensional |
| ¿Qué días y horas concentran los excesos de velocidad? | Matriz horaria de Curated |
| ¿Qué corredor tiene más alertas pendientes y mayor importe pendiente? | Intersección de Set de pendientes y Sorted Set sector-fecha, seguida de lectura de hashes |
| ¿Cuál es la velocidad promedio asociada a las alertas? | Agrupación por sector de las alertas recuperadas |

La Fase 4 implementa la consulta de alertas pendientes por corredor, ordenada por importe pendiente, y verifica los resultados contra Spark. Los demás indicadores históricos se encuentran materializados para su consulta posterior.

## 6. Evidencias y resultados de la ejecución completa

Ejecución humana local: 29/12/2026, modo `completo`, datos oficiales del proyecto. Los tiempos corresponden a una ejecución en un equipo local, no constituyen un benchmark distribuido ni una comparación de rendimiento contra MongoDB.

| Indicador | Resultado |
|---|---:|
| Multas históricas conciliadas | 4.937.732 |
| Recaudación histórica observada | 565.864.759,61 USD |
| Perfiles de corredores | 6 |
| Grupos de la matriz horaria | 168 |
| Resumen por hora | 24 |
| Resumen por tipo | 4 |
| Resumen diario | 192.228 |
| Total de registros históricos materializados | 192.430 |
| Alertas de Streaming | 18.088 |
| Ventanas cerradas | 6 |
| Total de registros de negocio en Redis | 210.524 |
| Importe pendiente simulado de alertas | 4.576.252,56 USD |
| Doble carga | PASS (85,78 s) |
| Consulta local de alertas | 1.212,57 ms |
| Coincidencia de conteos e importes Spark/Redis | PASS |
| Persistencia tras reinicio sin reescritura | PASS (40,6 s) |

Los resúmenes históricos representan distintas agrupaciones del mismo universo de 4.937.732 multas. No se deben sumar sus conteos de multas entre sí. Los 210.524 registros materializados no incluyen claves auxiliares de índices o estado de ejecución.

### Alertas pendientes por corredor

| Sector vial | Alertas pendientes | Importe pendiente (USD) |
|---|---:|---:|
| Mariscal Sucre | 3.066 | 782.079,50 |
| Ruta Viva | 3.047 | 764.913,79 |
| Guayasamín | 3.026 | 762.478,24 |
| 10 de Agosto | 2.988 | 759.526,74 |
| Simón Bolívar | 2.995 | 756.540,54 |
| Maldonado | 2.966 | 750.713,75 |
| **Total** | **18.088** | **4.576.252,56** |

Mariscal Sucre concentra el mayor número de alertas y el mayor importe pendiente de esta corrida sintética. El importe pendiente de Streaming no se interpreta como recaudación histórica.

### Archivos de evidencia

| Archivo | Comprobación |
|---|---|
| [01_redis_healthy.webp](evidencias/lab12/01_redis_healthy.webp) | Servicio Redis saludable |
| [02_lectura_spark_completa.webp](evidencias/lab12/02_lectura_spark_completa.webp) | 48 partes Curated y modo completo |
| [03_conexion_redis_alertas.webp](evidencias/lab12/03_conexion_redis_alertas.webp) | PONG, alertas y ventanas |
| [04_doble_carga_PASS.webp](evidencias/lab12/04_doble_carga_PASS.webp) | Idempotencia |
| [04b_indices_y_hashes.webp](evidencias/lab12/04b_indices_y_hashes.webp) | Índices y hashes cargados |
| [05_consultas_negocio.webp](evidencias/lab12/05_consultas_negocio.webp) | Consultas y conciliación exacta |
| [06_reinicio_redis_PONG.webp](evidencias/lab12/06_reinicio_redis_PONG.webp) | Reinicio y reconexión |
| [07_persistencia_PASS.webp](evidencias/lab12/07_persistencia_PASS.webp) | Persistencia sin escritura |
| [08_volumen_redis.webp](evidencias/lab12/08_volumen_redis.webp) | Volumen persistente en `/data` |
| [09_HGETALL_corredor.webp](evidencias/lab12/09_HGETALL_corredor.webp) | Perfil y JSON embebidos |
| [10_ZRANGE_sector_fecha.webp](evidencias/lab12/10_ZRANGE_sector_fecha.webp) | Índice cronológico de alertas |
| [validacion.json](evidencias/lab12/validacion.json) | Resultado de las validaciones automáticas |

## 7. Integración, entrega y uso de IA
Se realizaron todas las pruebas correspondientes al módulo NoSQL utilizando los datos completos del proyecto. Se comprobó que la información almacenada en Redis coincide con los resultados de Apache Spark, que no se generan duplicados al realizar una segunda carga y que los datos se mantienen después de reiniciar el contenedor.

Como siguiente paso, se debe integrar este módulo con el trabajo de los demás integrantes del grupo y verificar el funcionamiento del proyecto en conjunto. Una vez finalizada esta revisión, se podrá crear la etiqueta v3-nosql en GitHub.

Debido al tamaño de los archivos Parquet, los datos utilizados se encuentran almacenados en Google Drive. En GitHub se incluyen únicamente el notebook, la configuración de Redis, la documentación y las evidencias de las pruebas realizadas. Los archivos de configuración con credenciales y las dependencias del entorno se mantienen de forma local.
Se utilizó ChatGPT como apoyo para adaptar el laboratorio de MongoDB a Redis, desarrollar y revisar el código, diagnosticar errores del entorno Windows y organizar la documentación. 

# Diccionario de datos — Multas vehiculares de Quito

## Descripción general

El dataset fue generado mediante PySpark utilizando una semilla
fija de 42 y ocho particiones de generación. Contiene 5.000.000
de multas sintéticas base y 5.000 duplicados intencionales.

## Esquema de datos

| Atributo | Tipo de dato | Descripción |
|---|---|---|
| id_multa | LongType | Identificador secuencial de la multa. |
| placa_hash | StringType | Identificador sintético del vehículo procesado mediante SHA-256 y truncado a 16 caracteres. |
| fecha_hora | TimestampType | Fecha y hora de la infracción. |
| sector_vial | StringType | Corredor vial de Quito. |
| tipo_infraccion | StringType | Categoría de la infracción registrada. |
| velocidad_kmh | DoubleType | Velocidad registrada en kilómetros por hora. |
| valor_multa_usd | DoubleType | Valor económico de la multa en dólares. |
| estado_pago | StringType | Estado del pago de la multa. |

## Dominios de los atributos

- Sector vial: Simón Bolívar, Ruta Viva, Mariscal Sucre,
  Guayasamín, 10 de Agosto y Maldonado.
- Tipo de infracción: Exceso Velocidad, Pico y Placa,
  Semáforo Rojo y Estacionamiento.
- Estado de pago: Pagada, Pendiente, Impugnada y Anulada.
- Velocidad normal simulada: entre 30 y 140 km/h.
- Valor de multa: entre 46 y 460 USD.
- Rango histórico: enero a noviembre de 2026.
- Zona horaria: America/Guayaquil.

## Ruido controlado

| Tipo de ruido | Proporción configurada |
|---|---|
| Valores nulos en valor_multa_usd | Aproximadamente 5% |
| Velocidades superiores a 250 km/h | Aproximadamente 1% |
| Duplicados adicionales | 0,1% |

Los resultados exactos se encuentran en metricas_dataset.json.

## Consideraciones de privacidad

Se trabaja exclusivamente con identificadores de vehículos
sintéticos. Se aplica SHA-256 truncado para representar
los vehículos y permitir el análisis de reincidencia sin
utilizar placas reales.

## Integración

Todos los módulos del proyecto deben respetar los nombres,
tipos y dominios definidos en este diccionario y en el
archivo schema_multas.json.

Los patrones generados son simulados y no representan
estadísticas oficiales de movilidad de Quito.

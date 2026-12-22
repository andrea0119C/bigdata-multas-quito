# Diccionario de datos — Histórico de multas Quito

Fuente de las reglas: `dataset/contrato_datos.json` (versión 2.0.0). El esquema físico se encuentra en `dataset/schema_multas.json`.

| Campo | Tipo Spark | Descripción y dominio del histórico |
|---|---|---|
| id_multa | long | ID sintético entre 1 y 5.000.000; los múltiplos de 1.000 se duplican intencionalmente en Raw. |
| placa_hash | string | SHA-256 truncado a 16 caracteres hexadecimales sobre `vehiculo_sintetico_<id>`, con ID ficticio de 1 a 100.000. |
| fecha_hora | timestamp | Enero a noviembre de 2026; presentación en America/Guayaquil. |
| sector_vial | string | Simón Bolívar, Ruta Viva, Mariscal Sucre, Guayasamín, 10 de Agosto, Maldonado. |
| tipo_infraccion | string | Exceso Velocidad, Pico y Placa, Semáforo Rojo, Estacionamiento. |
| velocidad_kmh | double | Estacionamiento: 0; Exceso Velocidad: 110,01–140; Pico y Placa y Semáforo Rojo: 30–100. Ruido intencional: 251–350 solo en movimiento. |
| valor_multa_usd | double | 46–460 USD, o nulo por ruido intencional. |
| estado_pago | string | Pagada, Pendiente, Impugnada, Anulada. |

## Calidad del Raw

Se conservan aproximadamente 5 % de montos nulos, 1 % global de errores de radar y duplicados de los múltiplos de 1.000, como entradas para el procesamiento posterior. Los estacionamientos nunca reciben ruido de velocidad. Los rangos anteriores son de generación; las reglas de validación de entradas se consultan en el contrato común.

Los ocho campos del histórico se mantienen sin cambios. Los metadatos adicionales de Streaming no pertenecen al histórico.

Todos los datos son sintéticos y los umbrales son parámetros académicos, no límites legales.

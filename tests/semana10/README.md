# Semana 10 — Validación del procesamiento Batch

**Responsable:** Persona 5 — Pruebas, visualización e integración.

## Objetivo

Verificar la consistencia del histórico original y de los resúmenes generados durante el procesamiento Batch, utilizando PySpark 4.0.5 en Docker.

## Resultados obtenidos

- Registros originales: 5.005.000.
- Identificadores únicos: 5.000.000.
- Duplicados por identificador: 5.000.
- Valores nulos en multas: 250.436.
- Lecturas inválidas de radar: 49.936.
- Total depurado según los resúmenes: 4.937.801.
- Tiempo de profiling: 10,5569 segundos.
- Pruebas satisfactorias: 40 de 40.
- Pruebas fallidas: 0.

Se verificó la estructura de los ocho atributos, la consistencia de los resúmenes y la equivalencia entre las consultas DataFrame y SparkSQL.

La validación directa de las capas Curated y Quarantine no se realizó debido a que sus rutas no fueron configuradas.

## Conclusión

Los resultados obtenidos coinciden con las métricas de referencia del equipo. Las pruebas realizadas permiten comprobar la consistencia del histórico original y de los resúmenes Batch, sin modificar los datos de origen.
| # | Técnica | Evidencia | Con (s) | Sin (s) |
|---|---|---|---|---|
| 1 | Poda de columnas | ReadSchema: 1 columna frente a 17 | 4.1 | 63.1 |
| 2 | Predicate pushdown | PushedFilters en el plan; mismas filas | 2.4 | 2.7 |
| 3 | Poda de particiones | PartitionFilters con service_type/year/month | 1.6 | 8.3 |
| 4 | Escritura particionada + control de archivos | 11 particiones con 1-1 archivo(s) cada una | - | - |
| 5 | Overwrite dinámico por partición | reescribir yellow/1 no borra green/1 | - | - |
| 6 | Ajuste de shuffle.partitions | tiempos {200: 36.6, 64: 20.4, 8: 14.8} | 14.8 | 36.6 |
| 7 | Reglas con expresiones SQL (sin UDF) | plan sin PythonUDF: True | - | - |
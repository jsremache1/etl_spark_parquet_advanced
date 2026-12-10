# Pipeline ETL avanzado con PySpark y Parquet (NYC TLC)

Proyecto del II Parcial de **Modelado Avanzado de Base de Datos** (ESPE, Grupo 4).

El pipeline extrae archivos Parquet reales de viajes de la NYC Taxi & Limousine Commission (TLC) y archivos dañados del repositorio Apache Parquet Testing. Los organiza en un data lake por capas (raw, bronze, silver, gold, quarantine y audit), diagnostica y reconstruye los esquemas bajo un esquema canónico común, aplica reglas de calidad, separa los registros válidos de los rechazados y carga el resultado en **PostgreSQL**.

Repositorio: https://github.com/jsremache1/etl_spark_parquet_advanced

---

## 1. Estructura del proyecto

```
etl_spark_parquet_advanced/
├── main.py                     # punto de entrada del pipeline completo
├── config/etl_config.yaml      # parámetros externos
├── metadata/                   # esquemas esperados, esquema canónico, matriz de homologación y reglas
├── src/
│   ├── extract.py              # descarga de TLC, parquet-testing y archivos dañados sintéticos
│   ├── inventory.py            # inventario técnico (audit_file_inventory)
│   ├── file_probe.py           # sondeo de archivos con pyarrow, por grupo de filas
│   ├── schema_recovery.py      # diagnóstico de esquema, clasificación, cuarentena y esquema canónico
│   ├── transformations.py      # campos derivados, trip_id, duplicados y tablas gold
│   ├── quality_rules.py        # reglas de calidad, rechazados y métricas
│   ├── load.py                 # carga JDBC a PostgreSQL
│   ├── pipeline.py             # orquestador de las 10 etapas con conciliaciones
│   └── utils.py                # configuración, process_id, logger y sesión Spark
├── notebooks/                  # 01 a 06: desarrollo y evidencia de cada fase
├── jars/postgresql-42.7.15.jar # driver JDBC
├── evidencias/                 # resultados de consultas, optimizaciones y resumen JSON de cada ejecución
└── data/                       # data lake (no se versiona)
    ├── raw/        (yellow, green, fhvhv, bad_parquet)
    ├── bronze/     ├── silver/     ├── gold/
    ├── quarantine/ └── audit/
```

## 2. Preparar el entorno

El proyecto se desarrolló y probó en Windows 11 con:

| Componente | Versión usada |
|---|---|
| Python | 3.11.9 |
| PySpark | 3.5.1 (modo local, `local[*]`) |
| Java | JDK 11 o 17 (los que admite Spark 3.5) |
| pyarrow | 26.0.1 (solo para sondear archivos dañados) |
| PostgreSQL | 17.12 |
| Driver JDBC | postgresql-42.7.15.jar |

Pasos:

1. Instalar Java y definir `JAVA_HOME`.
2. En Windows, copiar `winutils.exe` y `hadoop.dll` (de la versión de Hadoop 3 que usa Spark 3.5) en `C:\hadoop\bin`. El código asigna `HADOOP_HOME=C:\hadoop` si la variable no existe.
3. Clonar el repositorio y crear el entorno virtual:

```bat
git clone https://github.com/jsremache1/etl_spark_parquet_advanced.git
cd etl_spark_parquet_advanced
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

En Linux o macOS, el entorno se activa con `source .venv/bin/activate`.

4. Comprobar que el driver JDBC esté en `jars/postgresql-42.7.15.jar`. Si falta, descargarlo de https://jdbc.postgresql.org/download/.

## 3. Base de datos utilizada

Se usó **PostgreSQL 17** como base de datos consultable. Para prepararla, ejecute en `psql` con un usuario administrador:

```sql
CREATE USER etl_user WITH PASSWORD 'su_contraseña';
CREATE DATABASE taxi_etl OWNER etl_user;
```

La contraseña no se guarda en el repositorio. El pipeline la lee de la variable de entorno indicada en `password_env`:

```bat
set PG_PASSWORD=su_contraseña          :: Windows (cmd)
$env:PG_PASSWORD="su_contraseña"       # Windows (PowerShell)
export PG_PASSWORD=su_contraseña       # Linux / macOS
```

El pipeline crea y reemplaza estas seis tablas (no hace falta crearlas antes):

| Tabla | Contenido | Clave primaria |
|---|---|---|
| `gold_trips_clean` | viajes válidos, uno por fila | `trip_id` |
| `gold_daily_revenue` | resumen por servicio y día | `service_type, trip_date` |
| `gold_location_performance` | resumen por servicio y par origen-destino | `service_type, pickup_location_id, dropoff_location_id` |
| `quality_rejected_records` | una fila por regla incumplida | (sin clave) |
| `quality_metrics_summary` | métricas por servicio, año y mes | (sin clave) |
| `audit_file_inventory` | inventario técnico de cada archivo y ejecución | (sin clave) |

## 4. Descargar los datos

**Opción automática (recomendada).** `python main.py` descarga lo que falte en `data/raw/`. La descarga es idempotente: si el archivo ya existe, no se vuelve a descargar.

- Viajes de TLC: se descargan desde `https://d37ci6vzurychx.cloudfront.net/trip-data/<servicio>_tripdata_<AAAA-MM>.parquet`, que es el enlace que publica la página oficial https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page.
- Archivos dañados: se clona solo la carpeta `bad_data` de https://github.com/apache/parquet-testing (clon disperso con `git`) y se copia a `data/raw/bad_parquet/archivos_provenientes_de_apache_parquet_testing/`. Por eso `git` debe estar instalado.
- Archivos dañados sintéticos: se generan en `data/raw/bad_parquet/sinteticos/` (archivo vacío, truncado sin footer, texto renombrado a `.parquet` y footer corrupto), para cubrir categorías que `bad_data` no trae.

**Opción manual.** Descargue los archivos desde la página de TLC y colóquelos así:

```
data/raw/yellow/year=2023/month=01/yellow_tripdata_2023-01.parquet
data/raw/green/year=2023/month=01/green_tripdata_2023-01.parquet
data/raw/fhvhv/year=2023/month=01/fhvhv_tripdata_2023-01.parquet
...
```

Archivos usados (11 en total, unos 2,6 GB):

| Servicio | Meses |
|---|---|
| yellow | 2023-01, 2023-02, 2023-03, 2023-04, 2022-01, 2022-02, 2021-01, 2020-01 |
| green | 2023-01, 2023-02 |
| fhvhv | 2023-01 |

## 5. Parámetros a configurar

### 5.1 Archivo `config/etl_config.yaml`

| Parámetro | Valor actual | Para qué sirve |
|---|---|---|
| `services` | `[yellow, green, fhvhv]` | servicios que se procesan |
| `years_months` | ver tabla anterior | meses de cada servicio |
| `rules.max_trip_minutes` | 480 | duración máxima antes de marcar el viaje como sospechoso |
| `rules.max_speed_mph` | 100 | velocidad irreal (se rechaza) |
| `rules.max_tip_pct` | 100 | propina sospechosa, en % de la tarifa |
| `rules.min_distance` | 0 | distancia mínima válida (se rechaza `<= 0`) |
| `spark.shuffle_partitions` | 8 | particiones de shuffle (con AQE activo) |
| `spark.driver_memory` | `4g` | memoria del driver |
| `spark.jars` | `jars/postgresql-42.7.15.jar` | driver JDBC |
| `spark.output_files_per_partition` | 1 | archivos de salida por partición (controla archivos pequeños) |
| `database.host` / `port` / `name` / `user` | `localhost` / 5432 / `taxi_etl` / `etl_user` | conexión a PostgreSQL |
| `database.password_env` | `PG_PASSWORD` | variable de entorno con la contraseña |
| `database.jdbc_batchsize` | 10000 | filas por lote en la carga JDBC |
| `run_mode` | `overwrite_partition` | sobrescritura dinámica por partición |
| `schema_reference` | yellow 2023-04, green 2023-02, fhvhv 2023-01 | mes que se toma como esquema esperado de cada servicio |
| `airport_zone_ids` | `[1, 132, 138]` | zonas de aeropuerto (EWR, JFK, LaGuardia) |
| `date_limits.min_pickup_date` / `max_pickup_date` | 2009-01-01 / 2026-12-01 | rango válido de fechas; es fijo para que repetir el proceso dé el mismo resultado |

Las reglas de calidad están en `metadata/business_rules.json`. Cada regla tiene nombre, columna, condición SQL, acción, etapa, tipo y motivos técnico y de negocio.

### 5.2 Parámetros de línea de comandos (`main.py`)

| Parámetro | Por defecto | Descripción |
|---|---|---|
| `--config` | `config/etl_config.yaml` | ruta del YAML |
| `--services` | los del YAML | `yellow green fhvhv` |
| `--months` | los del YAML | meses `AAAA-MM` a procesar |
| `--data-root` | `data` | carpeta de salida; **solo `data` se carga a PostgreSQL** |
| `--raw-root` | `data/raw` | carpeta de origen |
| `--no-bad-files` | (apagado) | no incluir archivos dañados |
| `--skip-download` | (apagado) | no descargar; usar solo lo que ya está en raw |
| `--skip-load` | (apagado) | no cargar a PostgreSQL |
| `--label` | vacío | etiqueta de la ejecución (aparece en la auditoría) |

## 6. Ejecutar el pipeline

Con el entorno activo y `PG_PASSWORD` definida, desde la raíz del proyecto:

```bat
:: ejecución completa: 11 archivos de TLC + archivos dañados + carga a PostgreSQL
python main.py --label completo_1

:: segunda ejecución, para demostrar idempotencia
python main.py --label completo_2

:: prueba rápida de 1 mes, sin tocar data/ ni PostgreSQL
python main.py --services yellow --months 2023-01 --no-bad-files --skip-load --data-root data_prueba --label prueba_1mes

:: prueba de escalabilidad con 4 meses
python main.py --services yellow --months 2023-01 2023-02 2023-03 2023-04 --no-bad-files --skip-load --data-root data_scal4 --label 4meses
```

El pipeline recorre 10 etapas y muestra su tiempo: `1_extract`, `2_inventory`, `3_schema_diagnosis`, `4_classification`, `5_bronze`, `6_silver`, `7_quality`, `8_gold`, `9_load` y `10_fingerprint`. Cada ejecución recibe un `process_id` único (por ejemplo `20261210T042910Z-39223c1f`). Si alguna conciliación falla, el pipeline se detiene **antes** de cargar a PostgreSQL.

La ejecución completa tarda más de una hora en una laptop con 4 GB para el driver. Como referencia, la etapa silver tardó unos 42 minutos y la carga de `gold_trips_clean` (unos 44 millones de filas) unos 13 minutos.

Los notebooks `notebooks/01_extraccion.ipynb` a `06_pipeline.ipynb` muestran el desarrollo y la evidencia de cada fase, y pueden ejecutarse en orden con `jupyter lab`.

## 7. Validar los resultados

1. **Resumen de la ejecución.** Cada ejecución guarda `evidencias/run_<label>_<process_id>.json` con el estado (`SUCCESS` o `FAILED`), los tiempos por etapa y las conciliaciones. Todas deben tener `"ok": true`:
   - `footer_vs_bronze`: filas declaradas en los footers frente a filas en bronze.
   - `bronze_vs_silver`, `metricas_total_vs_silver` y `total_igual_validos_mas_rechazados`.
   - `silver_final_vs_validos` y `gold_vs_valid_silver`.
   - viajes e ingresos de `gold_trips_clean` frente a `gold_daily_revenue` y `gold_location_performance`.
   - `carga_<tabla>`: filas en Spark frente a filas en PostgreSQL.
2. **Huella (fingerprint).** El mismo JSON trae la huella del data lake (`fingerprint`) y la de PostgreSQL (`fingerprint_pg`): filas, ingresos e identificadores únicos de cada tabla. Deben coincidir entre sí y entre `completo_1` y `completo_2`. La referencia está en `evidencias/baseline_fingerprint.json`.
3. **Consultas SQL obligatorias** (en `psql` o pgAdmin, base `taxi_etl`):

```sql
SELECT service_type, COUNT(*) AS total_trips, SUM(total_amount) AS total_revenue
FROM gold_trips_clean GROUP BY service_type ORDER BY total_revenue DESC;

SELECT service_type, year, month, total_records, valid_records, rejected_records, quality_percentage
FROM quality_metrics_summary ORDER BY year, month, service_type;

SELECT pickup_location_id, dropoff_location_id, COUNT(*) AS total_trips,
       SUM(total_amount) AS total_revenue, AVG(trip_duration_minutes) AS avg_duration
FROM gold_trips_clean GROUP BY pickup_location_id, dropoff_location_id
ORDER BY total_revenue DESC LIMIT 20;
```

Resultados esperados de la ejecución de referencia (también en `evidencias/fase7_consulta1.csv` a `fase7_consulta3.csv`):

| service_type | total_trips | total_revenue |
|---|---|---|
| yellow | 25.314.333 | 587.836.086,02 |
| fhvhv | 18.452.970 | 451.104.521,69 |
| green | 125.624 | 2.736.608,98 |

4. **Controles adicionales**:

```sql
-- no debe haber trip_id repetidos (diferencia = 0)
SELECT COUNT(*) - COUNT(DISTINCT trip_id) AS diferencia FROM gold_trips_clean;
-- archivos que no se pudieron leer y su motivo
SELECT file_name, read_status, error_message FROM audit_file_inventory WHERE read_status <> 'OK';
-- reglas que más rechazos generaron
SELECT rejection_rule, COUNT(*) FROM quality_rejected_records GROUP BY rejection_rule ORDER BY 2 DESC;
```

5. **Auditoría y cuarentena en el data lake.** El log de cada ejecución está en `data/audit/<process_id>.log`. Las ejecuciones quedan registradas en `data/audit/audit_pipeline_runs`. Los archivos dañados, con su categoría, excepción y acción recomendada, están en `data/quarantine/quarantined_files`, y su copia en `data/quarantine/files/`.

## 8. Idempotencia

- La descarga omite los archivos que ya existen.
- Las capas bronze, silver y gold se escriben con sobrescritura dinámica por partición (`service_type/year/month`). Reprocesar un mes no borra los demás.
- `trip_id` es un hash SHA-256 determinista: el mismo viaje recibe el mismo identificador en cualquier ejecución.
- La carga a PostgreSQL usa `truncate` y vuelve a crear las claves primarias, que garantizan la unicidad.
- Las tablas de auditoría crecen a propósito: cada ejecución añade sus filas con su propio `process_id`.

## 9. Integrantes

- Mateo Alexander Flores Hidalgo
- Kevin Daniel Llumiquinga Toapanta
- Jhonny Saul Remache Gualotuña

Docente: Ing. Magi Paul Díaz Zúñiga · NRC 36588

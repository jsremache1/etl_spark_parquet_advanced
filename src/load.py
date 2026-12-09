
# modulo de carga
import time
from pathlib import Path
from src.utils import jdbc_conf
from src.transformations import GOLD_TRIPS_COLS

# nombre en PostgreSQL -> (ruta Parquet, columnas o None, clave primaria o None); de menor a mayor tamaño
TABLES = {
    "audit_file_inventory":      ("data/audit/audit_file_inventory", None, None),
    "quality_metrics_summary":   ("data/audit/quality_metrics_summary", None, None),
    "gold_location_performance": ("data/gold/gold_location_performance", None,
                                  "service_type, pickup_location_id, dropoff_location_id"),
    "gold_daily_revenue":        ("data/gold/gold_daily_revenue", None, "service_type, trip_date"),
    "quality_rejected_records":  ("data/quarantine/quality_rejected_records", None, None),
    "gold_trips_clean":          ("data/gold/gold_trips_clean", GOLD_TRIPS_COLS, "trip_id"),
}
DRIVER = "org.postgresql.Driver"


def _url(cfg):
    url, props = jdbc_conf(cfg)
    url = url + ("&" if "?" in url else "?") + "reWriteBatchedInserts=true"
    return url, props


def run_sql(spark, cfg, sql):
    """Ejecuta DDL/DML en PostgreSQL usando el driver JDBC que ya carga Spark (sin psycopg2)."""
    url, props = _url(cfg)
    jvm = spark._sc._gateway.jvm
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    driver = jvm.java.lang.Class.forName(DRIVER, True, loader).newInstance()
    jp = jvm.java.util.Properties()
    jp.setProperty("user", props["user"])
    jp.setProperty("password", props["password"])
    conn = driver.connect(url, jp)
    try:
        st = conn.createStatement()
        st.execute(sql)
        st.close()
    finally:
        conn.close()


def read_sql(spark, cfg, sql):
    """Consulta SELECT en PostgreSQL y devuelve un DataFrame de Spark."""
    url, props = _url(cfg)
    return (spark.read.format("jdbc").options(**props)
            .option("url", url).option("driver", DRIVER).option("query", sql).load())


def load_table(spark, cfg, table, log=None):
    path, columns, pk = TABLES[table]
    db = cfg["database"]
    url, props = _url(cfg)
    df = spark.read.parquet(Path(path).resolve().as_posix())
    if columns:
        df = df.select(*columns)
    n_src = df.count()
    run_sql(spark, cfg, f"ALTER TABLE IF EXISTS {table} DROP CONSTRAINT IF EXISTS {table}_pk")
    t0 = time.time()
    (df.coalesce(int(db.get("jdbc_num_partitions", 4))).write.format("jdbc")
       .options(**props).option("url", url).option("driver", DRIVER)
       .option("dbtable", table).option("truncate", "true")
       .option("batchsize", int(db.get("jdbc_batchsize", 10000)))
       .mode("overwrite").save())
    t_load = time.time() - t0
    if pk:
        run_sql(spark, cfg, f"ALTER TABLE {table} ADD CONSTRAINT {table}_pk PRIMARY KEY ({pk})")
    n_db = read_sql(spark, cfg, f"SELECT COUNT(*) AS n FROM {table}").first()["n"]
    res = {"tabla": table, "filas_spark": n_src, "filas_postgres": n_db,
           "coinciden": n_src == n_db, "segundos": round(t_load)}
    if log:
        log.info(f"carga {res}")
    print(res)
    return res


def load_all(spark, cfg, log=None, only=None):
    return [load_table(spark, cfg, t, log) for t in TABLES if only is None or t in only]

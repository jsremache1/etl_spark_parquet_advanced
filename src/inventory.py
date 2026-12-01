
# inventario
import re
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               IntegerType, LongType, TimestampType)
from src.utils import schema_hash

INVENTORY_SCHEMA = StructType([
    StructField("process_id", StringType()),
    StructField("source_system", StringType()),
    StructField("service_type", StringType()),
    StructField("file_name", StringType()),
    StructField("file_path", StringType()),
    StructField("file_size_mb", DoubleType()),
    StructField("partition_year", IntegerType()),
    StructField("partition_month", IntegerType()),
    StructField("read_status", StringType()),
    StructField("record_count", LongType()),
    StructField("column_count", IntegerType()),
    StructField("schema_hash", StringType()),
    StructField("error_message", StringType()),
    StructField("processed_at", TimestampType()),
])

def check_physical(p):
    """Chequeo físico barato antes de Spark: tamaño y magic bytes PAR1."""
    size = p.stat().st_size
    if size == 0:
        return "EMPTY_FILE", "Archivo de 0 bytes"
    if size < 12:
        return "INVALID_PARQUET_FORMAT", f"Archivo demasiado pequeño ({size} bytes)"
    with open(p, "rb") as f:
        head = f.read(4); f.seek(-4, 2); tail = f.read(4)
    if head != b"PAR1" or tail != b"PAR1":
        return "INVALID_PARQUET_FORMAT", "Sin magic bytes PAR1 al inicio o al final"
    return None, None

def inventory_file(spark, path, raw_root, process_id, logger):
    p = Path(path)
    service = p.relative_to(raw_root).parts[0]
    m = re.search(r"year=(\d{4}).*month=(\d{2})", p.as_posix())
    row = {
        "process_id": process_id,
        "source_system": "apache_parquet_testing" if service == "bad_parquet" else "nyc_tlc",
        "service_type": service, "file_name": p.name, "file_path": p.as_posix(),
        "file_size_mb": round(p.stat().st_size / 1024**2, 3),
        "partition_year": int(m.group(1)) if m else None,
        "partition_month": int(m.group(2)) if m else None,
        "read_status": None, "record_count": None, "column_count": None,
        "schema_hash": None, "error_message": None,
        "processed_at": datetime.now(timezone.utc),
    }
    status, msg = check_physical(p)
    if status:
        row["read_status"], row["error_message"] = status, msg
        logger.warning(f"{p.name}: {status} - {msg}")
        return row
    try:
        df = spark.read.parquet(p.resolve().as_posix())
        row["column_count"] = len(df.columns)
        row["schema_hash"] = schema_hash(df.schema)
        row["record_count"] = df.count()
        df.limit(1).collect()               # fuerza leer datos reales, no solo el footer
        row["read_status"] = "OK"
        logger.info(f"{p.name}: OK ({row['record_count']} filas)")
    except Exception as e:
        row["read_status"] = "READ_ERROR"
        row["error_message"] = str(e)[:500]
        logger.error(f"{p.name}: READ_ERROR - {str(e)[:300]}")
    return row

def build_inventory(spark, raw_root, process_id, logger):
    raw_root = Path(raw_root)
    files = sorted(f for f in raw_root.rglob("*.parquet") if f.is_file())
    rows = [inventory_file(spark, f, raw_root, process_id, logger) for f in files]   # un archivo roto no detiene el resto
    return spark.createDataFrame(rows, schema=INVENTORY_SCHEMA)

def save_inventory(df, audit_root="data/audit"):
    out = (Path(audit_root) / "audit_file_inventory").resolve().as_posix()
    df.write.mode("append").parquet(out)    # la auditoría conserva historial: una ejecución = un process_id
    return out

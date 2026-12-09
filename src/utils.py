
# utilidades
import os, sys, uuid, hashlib, logging, yaml
from datetime import datetime, timezone

def load_config(path="config/etl_config.yaml"):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)

def new_process_id():
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}-{uuid.uuid4().hex[:8]}"

def schema_hash(spark_schema):
    texto = ";".join(f"{f.name}:{f.dataType.simpleString()}" for f in spark_schema.fields)
    return hashlib.sha256(texto.encode()).hexdigest()[:16]

def get_logger(process_id, log_dir="data/audit"):
    os.makedirs(log_dir, exist_ok=True)
    logger = logging.getLogger(process_id)
    logger.setLevel(logging.INFO)
    fh = logging.FileHandler(f"{log_dir}/{process_id}.log", encoding="utf-8")
    fh.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
    logger.addHandler(fh)
    return logger

def get_spark(cfg, app_name="etl_taxi"):
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
    from pyspark.sql import SparkSession
    s = cfg["spark"]
    return (SparkSession.builder.appName(app_name).master("local[*]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.jars", s["jars"])
            .config("spark.driver.memory", s["driver_memory"])
            .config("spark.sql.shuffle.partitions", s["shuffle_partitions"])
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC").getOrCreate())

def jdbc_conf(cfg):
    d = cfg["database"]
    url = f"jdbc:postgresql://{d['host']}:{d['port']}/{d['name']}"
    props = {"user": d["user"], "password": os.environ[d["password_env"]],
             "driver": "org.postgresql.Driver"}
    return url, props

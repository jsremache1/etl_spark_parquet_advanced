
# diagnosticar diferencias de esquema entre los archivos de origen 
# (NYC Taxi: yellow, green, fhvhv) y un esquema esperado
import json, re
from pathlib import Path
from pyspark.sql import functions as F

# Esquema canónico: mínimo del enunciado + improvement_surcharge y process_id.
CANONICAL_FIELDS = [
    ("trip_id", "string"), ("service_type", "string"), ("vendor_id", "string"),
    ("pickup_datetime", "timestamp"), ("dropoff_datetime", "timestamp"),
    ("passenger_count", "int"), ("trip_distance", "double"),
    ("pickup_location_id", "int"), ("dropoff_location_id", "int"), ("payment_type", "int"),
    ("fare_amount", "double"), ("extra_amount", "double"), ("mta_tax", "double"),
    ("tip_amount", "double"), ("tolls_amount", "double"), ("total_amount", "double"),
    ("congestion_surcharge", "double"), ("airport_fee", "double"),
    ("improvement_surcharge", "double"),
    ("year", "int"), ("month", "int"), ("source_file", "string"),
    ("ingestion_timestamp", "timestamp"), ("quality_status", "string"), ("process_id", "string"),
]

# canónico -> columna de origen (en minúsculas). Lo que no esté aquí queda NULL controlado.
MAPPINGS = {
    "yellow": {"vendor_id": "vendorid", "pickup_datetime": "tpep_pickup_datetime",
               "dropoff_datetime": "tpep_dropoff_datetime", "passenger_count": "passenger_count",
               "trip_distance": "trip_distance", "pickup_location_id": "pulocationid",
               "dropoff_location_id": "dolocationid", "payment_type": "payment_type",
               "fare_amount": "fare_amount", "extra_amount": "extra", "mta_tax": "mta_tax",
               "tip_amount": "tip_amount", "tolls_amount": "tolls_amount", "total_amount": "total_amount",
               "congestion_surcharge": "congestion_surcharge", "airport_fee": "airport_fee",
               "improvement_surcharge": "improvement_surcharge"},
    "green":  {"vendor_id": "vendorid", "pickup_datetime": "lpep_pickup_datetime",
               "dropoff_datetime": "lpep_dropoff_datetime", "passenger_count": "passenger_count",
               "trip_distance": "trip_distance", "pickup_location_id": "pulocationid",
               "dropoff_location_id": "dolocationid", "payment_type": "payment_type",
               "fare_amount": "fare_amount", "extra_amount": "extra", "mta_tax": "mta_tax",
               "tip_amount": "tip_amount", "tolls_amount": "tolls_amount", "total_amount": "total_amount",
               "congestion_surcharge": "congestion_surcharge",
               "improvement_surcharge": "improvement_surcharge"},
    "fhvhv":  {"vendor_id": "hvfhs_license_num", "pickup_datetime": "pickup_datetime",
               "dropoff_datetime": "dropoff_datetime", "trip_distance": "trip_miles",
               "pickup_location_id": "pulocationid", "dropoff_location_id": "dolocationid",
               "fare_amount": "base_passenger_fare", "tip_amount": "tips", "tolls_amount": "tolls",
               "congestion_surcharge": "congestion_surcharge", "airport_fee": "airport_fee"},
}

GENERATED = {"trip_id": "se genera en Fase 4", "service_type": "literal del servicio",
             "year": "carpeta year=", "month": "carpeta month=", "source_file": "nombre del archivo",
             "ingestion_timestamp": "current_timestamp()", "quality_status": "se asigna en Fase 5",
             "process_id": "parámetro de ejecución"}

def schema_dict(schema):
    return {f.name: f.dataType.simpleString() for f in schema.fields}

def export_schema(schema, path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(schema_dict(schema), indent=2), encoding="utf-8")

def partition_of(path):
    m = re.search(r"year=(\d{4}).*month=(\d{2})", Path(path).as_posix())
    return (int(m.group(1)), int(m.group(2))) if m else (None, None)

def diagnose(real, expected):
    """Compara esquema real vs esperado ignorando mayúsculas en los nombres."""
    r = {k.lower(): (k, v) for k, v in real.items()}
    e = {k.lower(): (k, v) for k, v in expected.items()}
    missing = [e[k][0] for k in e if k not in r]
    extra = [r[k][0] for k in r if k not in e]
    case_diff = {r[k][0]: e[k][0] for k in r if k in e and r[k][0] != e[k][0]}
    type_diff = {e[k][0]: [e[k][1], r[k][1]] for k in r if k in e and r[k][1] != e[k][1]}
    dup_names = len(r) != len(real)
    if missing:
        status = "RECUPERABLE_MISSING_COLUMNS"
    elif extra or case_diff or dup_names:
        status = "RECUPERABLE_SCHEMA_MISMATCH"
    elif type_diff:
        status = "RECUPERABLE_TYPE_CASTING"
    else:
        status = "SCHEMA_OK"
    return {"missing": missing, "extra": extra, "case_diff": case_diff,
            "type_diff": type_diff, "status": status}

def _num(cols, name):
    return F.col(name).cast("double") if name in cols else F.lit(None).cast("double")

def to_canonical(df, service, source_path, process_id):
    """Reconstruye un archivo al esquema canónico. Lo que no se puede convertir queda NULL (lo detecta Fase 5)."""
    year, month = partition_of(source_path)
    df = df.toDF(*[c.lower() for c in df.columns])     # normaliza nombres antes de mapear
    cols = set(df.columns)
    m = MAPPINGS[service]
    exprs = []
    for name, dtype in CANONICAL_FIELDS:
        if name == "service_type":          e = F.lit(service)
        elif name == "source_file":         e = F.lit(Path(source_path).name)
        elif name == "year":                e = F.lit(year)
        elif name == "month":               e = F.lit(month)
        elif name == "ingestion_timestamp": e = F.current_timestamp()
        elif name == "process_id":          e = F.lit(process_id)
        elif name == "total_amount" and service == "fhvhv":
            e = (_num(cols, "base_passenger_fare")
                 + F.coalesce(_num(cols, "tolls"), F.lit(0.0))
                 + F.coalesce(_num(cols, "sales_tax"), F.lit(0.0)))
        elif name in m and m[name] in cols: e = F.col(m[name])
        else:                               e = F.lit(None)      # columna ausente -> nulo controlado
        exprs.append(e.cast(dtype).alias(name))
    return df.select(*exprs)

def homologation_rows():
    rows = []
    for name, dtype in CANONICAL_FIELDS:
        def src(s):
            if name == "total_amount" and s == "fhvhv":
                return "base_passenger_fare + tolls + sales_tax"
            if name in GENERATED and name != "total_amount":
                return GENERATED[name]
            return MAPPINGS[s].get(name, "NULL (ausente)")
        rows.append((name, dtype, src("yellow"), src("green"), src("fhvhv")))
    return rows

def export_canonical(path="metadata/canonical_schema_trips.json"):
    Path(path).write_text(json.dumps([{"name": n, "type": t} for n, t in CANONICAL_FIELDS],
                                     indent=2), encoding="utf-8")

def export_homologation(path="metadata/homologation_matrix.json"):
    cols = ["canonical", "type", "yellow", "green", "fhvhv"]
    Path(path).write_text(json.dumps([dict(zip(cols, r)) for r in homologation_rows()],
                                     indent=2, ensure_ascii=False), encoding="utf-8")

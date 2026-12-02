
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

# ---------- Fase 3: clasificación de archivos y cuarentena ----------
import shutil, subprocess, sys

PROBE = Path(__file__).with_name("file_probe.py")
TRIP_PICKUP_NAMES = {"tpep_pickup_datetime", "lpep_pickup_datetime", "pickup_datetime"}

ACTIONS = {
    "NOT_RECOVERABLE_EMPTY_FILE": "Solicitar reenvío al proveedor; no hay datos que recuperar",
    "NOT_RECOVERABLE_CORRUPT_METADATA": "Solicitar reenvío al proveedor; conservar copia como evidencia del fallo",
    "NOT_RECOVERABLE_UNSUPPORTED_FORMAT": "Verificar el formato real del origen; convertir a Parquet válido o descartar",
    "PARTIALLY_RECOVERABLE": "Conservar lo recuperado como evidencia, solicitar reenvío y reprocesar al recibirlo",
    "RECUPERABLE_SCHEMA_MISMATCH": "Homologar al esquema canónico (renombrar, convertir tipos) y reprocesar",
    "RECUPERABLE_MISSING_COLUMNS": "Rellenar columnas ausentes con NULL controlado y registrar la omisión",
    "RECUPERABLE_TYPE_CASTING": "Convertir tipos al esquema canónico y revisar los nulos generados",
    "SCHEMA_OK": "Ninguna: se procesa hacia bronze",
}

def _is_unsupported(msg):
    m = (msg or "").lower()
    return any(k in m for k in ("not implemented", "unsupported", "not supported", "does not support", "codec", "unknown compression"))

def _error_class(cat):
    if cat.startswith("NOT_RECOVERABLE") or cat == "PARTIALLY_RECOVERABLE":
        return "FISICO"
    return "ESQUEMA" if cat.startswith("RECUPERABLE") else "NINGUNO"

def _recoverability(cat):
    if cat.startswith("NOT_RECOVERABLE"):
        return "NO_RECUPERABLE"
    return "PARCIAL" if cat == "PARTIALLY_RECOVERABLE" else "RECUPERABLE"

def _probe(path, deep):
    try:
        proc = subprocess.run([sys.executable, str(PROBE), str(path), "1" if deep else "0"],
                              capture_output=True, text=True, timeout=180)
        if proc.returncode != 0:
            return {"opened": False,
                    "error": f"el lector terminó de forma anormal (código {proc.returncode}): {proc.stderr[-200:]}"}
        return json.loads(proc.stdout.strip().splitlines()[-1])
    except subprocess.TimeoutExpired:
        return {"opened": False, "error": "tiempo de espera agotado al leer el archivo"}
    except Exception as e:
        return {"opened": False, "error": f"{type(e).__name__}: {str(e)[:200]}"}

def _classify(path, service, schema_status, deep, spark_status, spark_error):
    p = Path(path)
    res = {"rows_metadata": None, "rows_recovered": None, "cols_total": None, "cols_recovered": None}

    def done(cat, decision, stage, exc, detail=None, action=None):
        if spark_status:
            detail = (detail + " | " if detail else "") + f"Spark: {spark_status}" + \
                     (f" ({spark_error[:120]})" if spark_error else "")
        res.update(category=cat, decision=decision, failed_stage=stage, exception=exc, detail=detail,
                   recommended_action=action or ACTIONS[cat],
                   error_class=_error_class(cat), recoverability=_recoverability(cat))
        return res

    size = p.stat().st_size
    if size == 0:
        return done("NOT_RECOVERABLE_EMPTY_FILE", "QUARANTINE", "extraction", "Archivo de 0 bytes")
    with open(p, "rb") as f:
        head = f.read(4)
        f.seek(max(size - 4, 0))
        tail = f.read(4)
    if head != b"PAR1":
        return done("NOT_RECOVERABLE_UNSUPPORTED_FORMAT", "QUARANTINE", "extraction",
                    "No es un archivo Parquet: no empieza con los magic bytes PAR1")
    if size < 12 or tail != b"PAR1":
        return done("NOT_RECOVERABLE_CORRUPT_METADATA", "QUARANTINE", "extraction",
                    "Archivo truncado: falta el footer (no termina en PAR1)")

    info = _probe(p, deep)
    if not info.get("opened"):
        msg = info.get("error", "error desconocido")
        cat = "NOT_RECOVERABLE_UNSUPPORTED_FORMAT" if _is_unsupported(msg) else "NOT_RECOVERABLE_CORRUPT_METADATA"
        return done(cat, "QUARANTINE", "extraction", msg)
    res.update(rows_metadata=info["rows_metadata"], cols_total=info["cols_total"])
    if info["rows_metadata"] == 0:
        return done("NOT_RECOVERABLE_EMPTY_FILE", "QUARANTINE", "extraction",
                    "Parquet válido pero con 0 filas en el footer")

    detail = None
    if deep:
        res.update(rows_recovered=info["rows_recovered"], cols_recovered=info["cols_recovered"])
        detail = (f"{info['rg_ok']}/{info['rg_total']} grupos de filas legibles; "
                  f"{info['cols_recovered']}/{info['cols_total']} columnas legibles")
        if info["rows_recovered"] < info["rows_metadata"]:
            exc = " | ".join(info.get("errors", []))
            if info["rows_recovered"] == 0 and info["cols_recovered"] == 0:
                cat = "NOT_RECOVERABLE_UNSUPPORTED_FORMAT" if _is_unsupported(exc) else "NOT_RECOVERABLE_CORRUPT_METADATA"
                return done(cat, "QUARANTINE", "extraction", exc, detail)
            return done("PARTIALLY_RECOVERABLE", "QUARANTINE", "extraction", exc, detail)
        cols = [c.lower() for c in info.get("columns", [])]
        if not (set(cols) & TRIP_PICKUP_NAMES):
            return done("RECUPERABLE_SCHEMA_MISMATCH", "QUARANTINE", "schema_recovery",
                        f"Esquema fuera del dominio de viajes: {cols[:8]}", detail,
                        action="Datos legibles pero ajenos al dominio de viajes: conservar como evidencia de pruebas, no ingerir")

    cat = schema_status if schema_status in ("RECUPERABLE_SCHEMA_MISMATCH", "RECUPERABLE_MISSING_COLUMNS",
                                             "RECUPERABLE_TYPE_CASTING") else "SCHEMA_OK"
    return done(cat, "INGEST", None, None, detail)

def classify_file(path, service, schema_status=None, deep=False, spark_status=None, spark_error=None):
    """Nunca lanza excepciones: un archivo problemático no puede detener el pipeline."""
    try:
        return _classify(path, service, schema_status, deep, spark_status, spark_error)
    except Exception as e:
        cat = "NOT_RECOVERABLE_CORRUPT_METADATA"
        return {"category": cat, "decision": "QUARANTINE", "failed_stage": "extraction",
                "exception": f"Error inesperado al clasificar: {type(e).__name__}: {str(e)[:200]}",
                "rows_metadata": None, "rows_recovered": None, "cols_total": None, "cols_recovered": None,
                "detail": None, "recommended_action": ACTIONS[cat],
                "error_class": _error_class(cat), "recoverability": _recoverability(cat)}

def quarantine_copy(path, service, qroot="data/quarantine/files"):
    """Copia el archivo a cuarentena; el original queda intacto en raw/."""
    dest = Path(qroot) / service
    dest.mkdir(parents=True, exist_ok=True)
    target = dest / Path(path).name
    try:
        shutil.copy2(path, target)
        return target.as_posix()
    except Exception as e:
        return f"COPIA_FALLIDA: {e}"

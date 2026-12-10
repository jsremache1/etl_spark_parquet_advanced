
# Orquestador del pipeline completo: reutiliza las funciones de src/ sin cambiar su logica
import json, time
from contextlib import contextmanager
from datetime import datetime, timezone
from functools import reduce
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, LongType, IntegerType, TimestampType)

from src.utils import new_process_id, get_logger, get_spark, schema_hash
from src.extract import download_tlc, fetch_parquet_testing, make_synthetic_bad_files
from src.inventory import inventory_file, INVENTORY_SCHEMA, save_inventory
from src.schema_recovery import (diagnose, schema_dict, to_canonical, partition_of,
                                 classify_file, quarantine_copy)
from src.transformations import (write_partitioned, transform_silver, build_gold_trips,
                                 build_daily_revenue, build_location_performance)
from src.quality_rules import build_rules, apply_rules, explode_rejections, quality_metrics
import src.load as ld

DIAG_SCHEMA = StructType(
    [StructField(n, StringType()) for n in ["process_id", "service_type", "file_name", "schema_hash",
     "schema_status", "missing_columns", "extra_columns", "case_diff", "type_diff"]]
    + [StructField("processed_at", TimestampType())])

CLS_SCHEMA = StructType(
    [StructField(n, StringType()) for n in ["process_id", "service_type", "file_name", "file_path", "category",
                                            "decision", "error_class", "recoverability", "failed_stage",
                                            "exception_captured", "recommended_action"]]
    + [StructField("rows_metadata", LongType()), StructField("rows_recovered", LongType()),
       StructField("cols_total", IntegerType()), StructField("cols_recovered", IntegerType()),
       StructField("recovery_detail", StringType()), StructField("quarantine_copy_path", StringType()),
       StructField("processed_at", TimestampType())])

RUN_DDL = ("process_id string, label string, started_at timestamp, finished_at timestamp, status string, "
           "data_root string, services string, months string, partitions int, rows_footer long, rows_gold long, "
           "seconds_total double, stage_seconds string, error string")


class PipelineError(Exception):
    pass


def _abs(p):
    return Path(p).resolve().as_posix()


def _say(msg):
    print(msg, flush=True)


def _write_audit(df, path, retries=2):
    """Escritura de tablas pequenas de auditoria: un solo archivo y reintento (evita fallos de Mkdirs en Windows)."""
    for intento in range(1, retries + 1):
        try:
            df.coalesce(1).write.mode("append").parquet(_abs(path))
            return
        except Exception:
            if intento == retries:
                raise
            time.sleep(3)


def make_paths(data_root="data", raw_root=None):
    r = Path(data_root).as_posix()
    return {
        "root": r, "raw": Path(raw_root or "data/raw").as_posix(),
        "bronze": f"{r}/bronze/trips", "silver_t": f"{r}/silver/trips_transformed", "silver": f"{r}/silver/trips",
        "gold_trips": f"{r}/gold/gold_trips_clean", "gold_daily": f"{r}/gold/gold_daily_revenue",
        "gold_loc": f"{r}/gold/gold_location_performance",
        "rejected": f"{r}/quarantine/quality_rejected_records", "quarantined": f"{r}/quarantine/quarantined_files",
        "qfiles": f"{r}/quarantine/files", "metrics": f"{r}/audit/quality_metrics_summary", "audit": f"{r}/audit",
    }


def select_files(cfg, services=None, months=None):
    out = []
    for s in (services or cfg["services"]):
        for ym in cfg["years_months"].get(s, []):
            if months is None or ym in months:
                out.append((s, ym))
    if not out:
        raise PipelineError("la seleccion de servicios/meses no coincide con ningun archivo del YAML")
    return out


def raw_file(raw, service, ym):
    y, m = ym.split("-")
    return Path(raw, service, f"year={y}", f"month={m}", f"{service}_tripdata_{ym}.parquet")


@contextmanager
def _stage(name, timings, log):
    t0 = time.time()
    log.info(f"== inicio {name}")
    _say(f"[{name}] inicio")
    try:
        yield
    finally:
        timings[name] = round(time.time() - t0, 1)
        log.info(f"== fin {name}: {timings[name]} s")
        _say(f"[{name}] fin: {timings[name]} s")


def _check(name, a, b, checks, log):
    ok = (a == b)
    checks[name] = {"a": str(a), "b": str(b), "ok": ok}
    (log.info if ok else log.error)(f"conciliacion {name}: {a} vs {b} -> {ok}")
    _say(f"   conciliacion {name}: {a} | {b} | {'OK' if ok else 'FALLA'}")
    return ok


def _in_parts(parts):
    return reduce(lambda a, b: a | b,
                  [(F.col("service_type") == s) & (F.col("year") == y) & (F.col("month") == m) for s, y, m in parts])


def _daily_quality(silver_t, silver_f):
    """Calidad diaria sin reaplicar reglas: rechazados = filas transformadas - filas aceptadas en silver final."""
    tot = (silver_t.withColumn("trip_date", F.to_date("pickup_datetime"))
           .groupBy("service_type", "trip_date").agg(F.count("*").alias("total_records")))
    acc = (silver_f.withColumn("trip_date", F.to_date("pickup_datetime"))
           .groupBy("service_type", "trip_date").agg(F.count("*").alias("accepted")))
    return (tot.join(acc, ["service_type", "trip_date"], "left")
            .withColumn("rejected_records", (F.col("total_records") - F.coalesce(F.col("accepted"), F.lit(0))).cast("long"))
            .select("service_type", "trip_date", F.col("total_records").cast("long").alias("total_records"),
                    "rejected_records"))


def fingerprint_lake(spark, P):
    def row(df, *aggs):
        return {k: str(v) for k, v in df.agg(*aggs).first().asDict().items()}
    rd = lambda k: spark.read.parquet(_abs(P[k]))
    return {
        "gold_trips_clean": row(rd("gold_trips"), F.count("*").alias("filas"),
                                F.round(F.sum("total_amount"), 2).alias("ingresos"),
                                F.countDistinct("trip_id").alias("ids_unicos")),
        "gold_daily_revenue": row(rd("gold_daily"), F.count("*").alias("filas"), F.sum("total_trips").alias("viajes"),
                                  F.round(F.sum("total_revenue"), 2).alias("ingresos"),
                                  F.sum("rejected_records").alias("rechazados")),
        "gold_location_performance": row(rd("gold_loc"), F.count("*").alias("filas"),
                                         F.sum("total_trips").alias("viajes"),
                                         F.round(F.sum("total_revenue"), 2).alias("ingresos"),
                                         F.sum("suspicious_trip_count").alias("sospechosos")),
        "quality_metrics_summary": row(rd("metrics"), F.count("*").alias("filas"),
                                       F.sum("total_records").alias("total"), F.sum("valid_records").alias("validos"),
                                       F.sum("rejected_records").alias("rechazados")),
        "quality_rejected_records": row(rd("rejected"), F.count("*").alias("filas")),
    }


PG_FINGERPRINT = {
    "gold_trips_clean": "SELECT COUNT(*) AS filas, ROUND(SUM(total_amount),2) AS ingresos, COUNT(DISTINCT trip_id) AS ids_unicos FROM gold_trips_clean",
    "gold_daily_revenue": "SELECT COUNT(*) AS filas, SUM(total_trips) AS viajes, ROUND(SUM(total_revenue),2) AS ingresos, SUM(rejected_records) AS rechazados FROM gold_daily_revenue",
    "gold_location_performance": "SELECT COUNT(*) AS filas, SUM(total_trips) AS viajes, ROUND(SUM(total_revenue),2) AS ingresos, SUM(suspicious_trip_count) AS sospechosos FROM gold_location_performance",
    "quality_metrics_summary": "SELECT COUNT(*) AS filas, SUM(total_records) AS total, SUM(valid_records) AS validos, SUM(rejected_records) AS rechazados FROM quality_metrics_summary",
    "quality_rejected_records": "SELECT COUNT(*) AS filas FROM quality_rejected_records",
}


def fingerprint_pg(spark, cfg):
    return {t: {k: str(v) for k, v in ld.read_sql(spark, cfg, q).first().asDict().items()}
            for t, q in PG_FINGERPRINT.items()}


def _save_run(spark, P, s):
    row = (s["process_id"], s.get("label"), datetime.fromisoformat(s["started_at"]),
           datetime.fromisoformat(s["finished_at"]), s["status"], s["data_root"], ",".join(s["services"]),
           ",".join(s["months"]), s.get("partitions"), s.get("rows_footer"), s.get("rows_gold"),
           float(s["seconds_total"]), json.dumps(s["stage_seconds"]), s.get("error"))
    _write_audit(spark.createDataFrame([row], RUN_DDL), f"{P['audit']}/audit_pipeline_runs")


def run_pipeline(cfg, process_id=None, services=None, months=None, data_root="data", raw_root=None,
                 include_bad_files=True, skip_download=False, skip_load=False, spark=None, label=""):
    started = datetime.now(timezone.utc)
    t_run = time.time()
    P = make_paths(data_root, raw_root)
    process_id = process_id or new_process_id()
    log = get_logger(process_id, log_dir=P["audit"])
    spark = spark or get_spark(cfg)
    n_files = cfg["spark"]["output_files_per_partition"]
    selection = select_files(cfg, services, months)
    timings, checks = {}, {}
    summary = {"process_id": process_id, "label": label, "data_root": P["root"], "raw_root": P["raw"],
               "services": sorted({s for s, _ in selection}), "months": sorted({ym for _, ym in selection}),
               "selection": [f"{s}:{ym}" for s, ym in selection], "include_bad_files": include_bad_files,
               "started_at": started.isoformat(), "stage_seconds": timings, "checks": checks, "status": "FAILED"}
    _say(f"PIPELINE {process_id} | data_root={P['root']} | archivos TLC: {len(selection)} | etiqueta: {label or '-'}")
    log.info(f"inicio pipeline {process_id} seleccion={summary['selection']} data_root={P['root']}")
    try:
        # 1. extraccion (idempotente: no descarga lo que ya existe)
        with _stage("1_extract", timings, log):
            missing = set()
            if not skip_download:
                for s, ym in selection:
                    path, _ = download_tlc(s, ym, P["raw"], log)
                    if path is None:
                        missing.add(f"{s}-{ym}")
            missing |= {f"{s}-{ym}" for s, ym in selection if not raw_file(P["raw"], s, ym).exists()}
            if missing:
                raise PipelineError(f"faltan archivos de origen: {sorted(missing)}")
            bad = Path(P["raw"]) / "bad_parquet"
            if include_bad_files:
                pt = bad / "archivos_provenientes_de_apache_parquet_testing"
                if not (pt.exists() and any(pt.iterdir())):
                    fetch_parquet_testing(P["raw"], log)
                if not (bad / "sinteticos").exists():
                    make_synthetic_bad_files(P["raw"], raw_file(P["raw"], *selection[0]), log)

        # 2. inventario (la auditoria conserva historial por process_id)
        with _stage("2_inventory", timings, log):
            files = [raw_file(P["raw"], s, ym) for s, ym in selection]
            if include_bad_files and (Path(P["raw"]) / "bad_parquet").exists():
                files += sorted(f for f in (Path(P["raw"]) / "bad_parquet").rglob("*.parquet") if f.is_file())
            inv_rows = [inventory_file(spark, f, Path(P["raw"]), process_id, log) for f in files]
            _write_audit(spark.createDataFrame(inv_rows, schema=INVENTORY_SCHEMA), f"{P['audit']}/audit_file_inventory")
            inv_info = {r["file_name"]: (r["read_status"], r["error_message"]) for r in inv_rows}

        # 3. diagnostico de esquema contra el archivo de referencia de cada servicio
        with _stage("3_schema_diagnosis", timings, log):
            expected = {}
            for s in {s for s, _ in selection}:
                ref = raw_file(P["raw"], s, cfg["schema_reference"][s])
                expected[s] = schema_dict(spark.read.parquet(_abs(ref)).schema)
            schema_status, drows = {}, []
            for s, ym in selection:
                p = raw_file(P["raw"], s, ym)
                try:
                    schema = spark.read.parquet(_abs(p)).schema
                    d = diagnose(schema_dict(schema), expected[s])
                    h = schema_hash(schema)
                except Exception as e:
                    d = {"missing": [], "extra": [], "case_diff": {}, "type_diff": {}, "status": "UNREADABLE"}
                    h = None
                    log.error(f"{p.name}: no se pudo leer el esquema: {str(e)[:200]}")
                schema_status[p.name] = d["status"]
                drows.append((process_id, s, p.name, h, d["status"], json.dumps(d["missing"]),
                              json.dumps(d["extra"]), json.dumps(d["case_diff"]), json.dumps(d["type_diff"]),
                              datetime.now(timezone.utc)))
            _write_audit(spark.createDataFrame(drows, schema=DIAG_SCHEMA), f"{P['audit']}/audit_schema_diagnosis")

        # 4. clasificacion y cuarentena de archivos
        with _stage("4_classification", timings, log):
            cls_rows, ingest = [], []
            for f in files:
                service = f.relative_to(P["raw"]).parts[0]
                st, err = inv_info.get(f.name, (None, None))
                r = classify_file(f, service, schema_status.get(f.name), deep=(service == "bad_parquet"),
                                  spark_status=st, spark_error=err)
                copia = quarantine_copy(f, service, qroot=P["qfiles"]) if r["decision"] == "QUARANTINE" else None
                (log.warning if r["decision"] == "QUARANTINE" else log.info)(
                    f"{f.name}: {r['category']} -> {r['decision']} | {r['exception']}")
                cls_rows.append((process_id, service, f.name, f.as_posix(), r["category"], r["decision"],
                                 r["error_class"], r["recoverability"], r["failed_stage"], r["exception"],
                                 r["recommended_action"], r["rows_metadata"], r["rows_recovered"], r["cols_total"],
                                 r["cols_recovered"], r["detail"], copia, datetime.now(timezone.utc)))
                if r["decision"] == "INGEST":
                    ingest.append((service, f.name, f.as_posix(), r["rows_metadata"] or 0))
            cls = spark.createDataFrame(cls_rows, schema=CLS_SCHEMA)
            _write_audit(cls, f"{P['audit']}/audit_file_classification")
            (cls.filter("decision = 'QUARANTINE'").withColumnRenamed("category", "rejection_reason")
             .select("process_id", "service_type", "file_name", "file_path", "quarantine_copy_path",
                     "rejection_reason", "exception_captured", "failed_stage", "recommended_action",
                     "rows_metadata", "rows_recovered", "recovery_detail", "processed_at")
             .coalesce(1).write.mode("append").parquet(_abs(P["quarantined"])))
            if not ingest:
                raise PipelineError("ningun archivo quedo en estado INGEST")
            total_footer = sum(i[3] for i in ingest)
            parts = sorted({(s, *partition_of(fp)) for s, _, fp, _ in ingest})
            cond = _in_parts(parts)
            summary.update(partitions=len(parts), rows_footer=total_footer,
                           quarantined_files=sum(1 for r in cls_rows if r[5] == "QUARANTINE"))

        # 5. raw -> bronze, archivo por archivo
        with _stage("5_bronze", timings, log):
            failures = []
            for service, name, fp, _ in ingest:
                p = Path(fp)
                try:
                    df = to_canonical(spark.read.parquet(p.resolve().as_posix()), service, p.as_posix(), process_id)
                    write_partitioned(df, P["bronze"], n_files)
                    log.info(f"{name}: bronze escrito")
                except Exception as e:
                    failures.append(name)
                    log.error(f"{name}: bronze fallo: {str(e)[:300]}")
            bronze_total = spark.read.parquet(_abs(P["bronze"])).filter(cond).count()
            _check("footer_vs_bronze", total_footer, bronze_total, checks, log)
            if failures:
                log.error(f"archivos con error en bronze: {failures}")

        # 6. bronze -> silver transformado
        with _stage("6_silver", timings, log):
            bronze = spark.read.parquet(_abs(P["bronze"]))
            for s, y, m in parts:
                part = bronze.filter((F.col("service_type") == s) & (F.col("year") == y) & (F.col("month") == m))
                write_partitioned(transform_silver(part, cfg), P["silver_t"], n_files)
                log.info(f"silver transformado: {s} {y}-{m:02d}")
            silver_t = spark.read.parquet(_abs(P["silver_t"]))
            silver_total = silver_t.filter(cond).count()
            _check("bronze_vs_silver", bronze_total, silver_total, checks, log)

        # 7. reglas de calidad: silver final, rechazados y metricas
        with _stage("7_quality", timings, log):
            rules = build_rules(cfg)
            for s, y, m in parts:
                df = apply_rules(silver_t.filter((F.col("service_type") == s) & (F.col("year") == y)
                                                 & (F.col("month") == m)), rules)
                write_partitioned(quality_metrics(df, process_id), P["metrics"], n_files)
                write_partitioned(df.filter(~F.col("is_rejected")).drop("violated_rules", "is_rejected"),
                                  P["silver"], n_files)
                write_partitioned(explode_rejections(df.filter(F.col("is_rejected")), rules, process_id),
                                  P["rejected"], n_files)
                log.info(f"calidad aplicada: {s} {y}-{m:02d}")
            met = (spark.read.parquet(_abs(P["metrics"])).filter(cond)
                   .agg(F.sum("total_records"), F.sum("valid_records"), F.sum("rejected_records")).first())
            silver_f = spark.read.parquet(_abs(P["silver"]))
            _check("metricas_total_vs_silver", met[0], silver_total, checks, log)
            _check("total_igual_validos_mas_rechazados", met[0], met[1] + met[2], checks, log)
            _check("silver_final_vs_validos", silver_f.filter(cond).count(), met[1], checks, log)
            summary["rows_rejected"] = met[2]

        # 8. capa gold
        with _stage("8_gold", timings, log):
            for s, y, m in parts:
                part = silver_f.filter((F.col("service_type") == s) & (F.col("year") == y) & (F.col("month") == m))
                write_partitioned(build_gold_trips(part), P["gold_trips"], n_files)
                log.info(f"gold_trips_clean: {s} {y}-{m:02d}")
            gold_trips = spark.read.parquet(_abs(P["gold_trips"]))
            n_gold = gold_trips.filter(cond).count()
            n_valid = silver_f.filter(cond & (F.col("quality_status") == "VALID")).count()
            _check("gold_vs_valid_silver", n_gold, n_valid, checks, log)
            summary["rows_gold"] = n_gold

            gold_daily = build_daily_revenue(gold_trips, _daily_quality(silver_t, silver_f))
            gold_daily.write.mode("overwrite").parquet(_abs(P["gold_daily"]))
            gold_loc = build_location_performance(gold_trips, silver_f)
            gold_loc.write.mode("overwrite").parquet(_abs(P["gold_loc"]))

            gd = spark.read.parquet(_abs(P["gold_daily"]))
            gl = spark.read.parquet(_abs(P["gold_loc"]))
            gt = gold_trips.agg(F.count("*"), F.sum("total_amount")).first()
            dd = gd.agg(F.sum("total_trips"), F.sum("total_revenue")).first()
            ll = gl.agg(F.sum("total_trips"), F.sum("total_revenue")).first()
            _check("viajes_trips_vs_diario", gt[0], dd[0], checks, log)
            _check("viajes_trips_vs_ubicaciones", gt[0], ll[0], checks, log)
            _check("ingresos_trips_vs_diario", gt[1], dd[1], checks, log)
            _check("ingresos_trips_vs_ubicaciones", gt[1], ll[1], checks, log)

        failed = [k for k, v in checks.items() if not v["ok"]]
        if failed or failures:
            raise PipelineError(f"conciliaciones fallidas: {failed} | archivos con error en bronze: {failures}")

        # 9. carga a PostgreSQL (solo el data lake principal)
        loaded = False
        with _stage("9_load", timings, log):
            if skip_load:
                _say("   carga omitida (--skip-load)")
            elif P["root"] != "data":
                _say("   carga omitida: solo se carga el data lake principal (data_root = data)")
            else:
                res = ld.load_all(spark, cfg, log)
                summary["load"] = res
                for r in res:
                    _check("carga_" + r["tabla"], r["filas_spark"], r["filas_postgres"], checks, log)
                loaded = all(r["coinciden"] for r in res)
                if not loaded:
                    raise PipelineError("la carga a PostgreSQL no coincide con Spark")

        # 10. huella del resultado (sirve para comparar ejecuciones)
        with _stage("10_fingerprint", timings, log):
            summary["fingerprint"] = fingerprint_lake(spark, P)
            if loaded:
                summary["fingerprint_pg"] = fingerprint_pg(spark, cfg)

        summary["status"] = "SUCCESS"
    except Exception as e:
        summary["error"] = f"{type(e).__name__}: {str(e)[:500]}"
        log.exception("pipeline fallido")
        raise
    finally:
        summary["seconds_total"] = round(time.time() - t_run, 1)
        summary["finished_at"] = datetime.now(timezone.utc).isoformat()
        try:
            _save_run(spark, P, summary)
        except Exception as e2:
            log.error(f"no se pudo registrar la ejecucion: {e2}")
    _say(f"PIPELINE {process_id} {summary['status']} en {summary['seconds_total']} s")
    return summary

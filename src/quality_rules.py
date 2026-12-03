
# reglas
import json
from pathlib import Path
from pyspark.sql import functions as F

def build_rules(cfg):
    r, d = cfg["rules"], cfg["date_limits"]

    def rule(name, column, cond, rtype, tech, biz, value_expr=None):
        return {"name": name, "column": column, "condition": cond, "action": "REJECT",
                "stage": "quality_validation", "type": rtype,
                "value_expr": value_expr or f"coalesce(cast({column} as string), 'NULL')",
                "technical_reason": tech, "business_reason": biz}

    return [
        rule("R_NULL_PICKUP", "pickup_datetime", "pickup_datetime IS NULL", "NULL_CRITICAL",
             "pickup_datetime es nulo o no se pudo convertir a timestamp", "Sin fecha de recogida no se puede ubicar el viaje"),
        rule("R_NULL_DROPOFF", "dropoff_datetime", "dropoff_datetime IS NULL", "NULL_CRITICAL",
             "dropoff_datetime es nulo o no se pudo convertir a timestamp", "Sin fecha de bajada no se puede calcular la duración"),
        rule("R_NULL_PU_LOCATION", "pickup_location_id", "pickup_location_id IS NULL", "NULL_CRITICAL",
             "pickup_location_id es nulo", "Sin zona de origen el viaje no entra en el análisis por zonas"),
        rule("R_NULL_DO_LOCATION", "dropoff_location_id", "dropoff_location_id IS NULL", "NULL_CRITICAL",
             "dropoff_location_id es nulo", "Sin zona de destino el viaje no entra en el análisis por zonas"),
        rule("R_NULL_DISTANCE", "trip_distance", "trip_distance IS NULL", "NULL_CRITICAL",
             "trip_distance es nulo", "Sin distancia no se pueden calcular velocidad ni tarifa por milla"),
        rule("R_NULL_TOTAL", "total_amount", "total_amount IS NULL", "NULL_CRITICAL",
             "total_amount es nulo", "Sin monto total el ingreso del viaje no se puede contabilizar"),
        rule("R_DATE_ORDER", "pickup_datetime,dropoff_datetime", "pickup_datetime > dropoff_datetime", "DATE_INVALID",
             "pickup_datetime es posterior a dropoff_datetime", "Un viaje no puede terminar antes de empezar",
             "concat(cast(pickup_datetime as string), ' > ', cast(dropoff_datetime as string))"),
        rule("R_DATE_RANGE", "pickup_datetime",
             f"pickup_datetime < to_timestamp('{d['min_pickup_date']}') OR pickup_datetime > to_timestamp('{d['max_pickup_date']}')",
             "DATE_INVALID", f"pickup_datetime fuera de [{d['min_pickup_date']}, {d['max_pickup_date']}]",
             "Fecha imposible: anterior al inicio de los registros de TLC o posterior a la fecha de proceso"),
        rule("R_PARTITION", "pickup_datetime,year,month",
             "year(pickup_datetime) <> `year` OR month(pickup_datetime) <> `month`", "PARTITION_INTEGRITY",
             "El año/mes de pickup_datetime no coincide con la partición del archivo",
             "El viaje está en un archivo de otro mes; distorsionaría los resúmenes diarios",
             "concat(cast(pickup_datetime as string), ' vs partición ', cast(`year` as string), '-', cast(`month` as string))"),
        rule("R_NEG_FARE", "fare_amount", "fare_amount < 0", "AMOUNT_INVALID",
             "fare_amount < 0", "Una tarifa negativa no es un ingreso válido (ajuste o error de captura)"),
        rule("R_NEG_TOTAL", "total_amount", "total_amount < 0", "AMOUNT_INVALID",
             "total_amount < 0", "Un total negativo distorsiona los ingresos agregados"),
        rule("R_DISTANCE", "trip_distance", f"trip_distance <= {r['min_distance']}", "DISTANCE_INVALID",
             f"trip_distance <= {r['min_distance']}", "Un viaje sin recorrido no es analizable"),
        rule("R_DURATION", "trip_duration_minutes", "trip_duration_minutes <= 0", "DURATION_INVALID",
             "trip_duration_minutes <= 0", "Duración no positiva: el viaje no pudo ocurrir así"),
        rule("R_SPEED", "average_speed_mph", f"average_speed_mph > {r['max_speed_mph']}", "SPEED_UNREAL",
             f"average_speed_mph > {r['max_speed_mph']}", "Velocidad irreal para un viaje urbano"),
        rule("R_DUPLICATE", "trip_id", "duplicate_rank > 1", "TECHNICAL_DUPLICATE",
             "trip_id repetido dentro de la partición", "El mismo viaje contado dos veces infla los ingresos",
             "cast(duplicate_rank as string)"),
    ]

FLAG_RULES_DOC = [
    {"name": "S_TOTAL_NONPOSITIVE", "note": "total_amount <= 0; los negativos se rechazan, el 0 queda sospechoso"},
    {"name": "S_DURATION_TOO_LONG", "note": "duración > max_trip_minutes; solo se marca"},
    {"name": "S_TIP_PCT", "note": "propina > max_tip_pct; solo se marca"},
    {"name": "S_DISTANCE, S_FARE_NEGATIVE, S_DURATION_NONPOSITIVE, S_SPEED, S_DATE_ORDER, S_FUTURE_PICKUP",
     "note": "se marcan en Fase 4 y, por ser inválidas, las filas se rechazan por las reglas R_*"},
]

def export_rules(rules, path="metadata/business_rules.json"):
    Path(path).write_text(json.dumps({"reject_rules": rules, "flag_rules": FLAG_RULES_DOC},
                                     indent=2, ensure_ascii=False), encoding="utf-8")

def apply_rules(df, rules):
    flags = [F.when(F.expr(r["condition"]), F.lit(r["name"])) for r in rules]
    df = df.withColumn("violated_rules", F.filter(F.array(*flags), lambda x: x.isNotNull()))
    df = df.withColumn("is_rejected", F.size("violated_rules") > 0)
    return df.withColumn("quality_status",
        F.when(F.col("is_rejected"), "REJECTED").when(F.col("is_suspicious_trip"), "SUSPICIOUS").otherwise("VALID"))

def explode_rejections(rej, rules, process_id):
    """Una fila por cada regla incumplida, con su valor original y sus motivos."""
    structs = [F.when(F.expr(r["condition"]), F.struct(
        F.lit(r["name"]).alias("rule"), F.lit(r["column"]).alias("column"),
        F.expr(r["value_expr"]).alias("original_value"),
        F.lit(r["technical_reason"]).alias("technical_reason"),
        F.lit(r["business_reason"]).alias("business_reason"))) for r in rules]
    ex = rej.withColumn("v", F.explode(F.filter(F.array(*structs), lambda x: x.isNotNull())))
    return ex.select(
        F.lit(process_id).alias("process_id"), "trip_id", "service_type", "source_file",
        F.lit("quality_validation").alias("rejection_stage"),
        F.col("v.rule").alias("rejection_rule"), F.col("v.column").alias("rejection_column"),
        F.col("v.original_value").alias("original_value"),
        F.col("v.technical_reason").alias("technical_reason"),
        F.col("v.business_reason").alias("business_reason"),
        F.current_timestamp().alias("rejected_at"), "year", "month")

def quality_metrics(df, process_id):
    return (df.groupBy("service_type", "year", "month").agg(
            F.count("*").alias("total_records"),
            F.sum(F.when(~F.col("is_rejected"), 1).otherwise(0)).alias("valid_records"),
            F.sum(F.when(F.col("is_rejected"), 1).otherwise(0)).alias("rejected_records"),
            F.sum(F.when(F.array_contains("violated_rules", "R_DUPLICATE"), 1).otherwise(0)).alias("duplicate_records"),
            F.sum(F.when(F.exists("violated_rules", lambda x: x.startswith("R_NULL_")), 1).otherwise(0)).alias("null_critical_records"),
            F.sum(F.when(~F.col("is_rejected") & F.col("is_suspicious_trip"), 1).otherwise(0)).alias("suspicious_records"))
        .withColumn("quality_percentage", F.round(F.col("valid_records") / F.col("total_records") * 100, 2))
        .withColumn("process_id", F.lit(process_id))
        .withColumn("processed_at", F.current_timestamp())
        .select("process_id", "service_type", "year", "month", "total_records", "valid_records",
                "rejected_records", "duplicate_records", "null_critical_records", "suspicious_records",
                "quality_percentage", "processed_at"))

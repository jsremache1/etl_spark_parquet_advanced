
#transformaciones
from pathlib import Path
from pyspark.sql import functions as F, Window

AMOUNT_COLS = ["fare_amount", "extra_amount", "mta_tax", "tip_amount", "tolls_amount",
               "total_amount", "congestion_surcharge", "airport_fee", "improvement_surcharge"]

KEY_COLS = ["service_type", "vendor_id", "pickup_datetime", "dropoff_datetime", "pickup_location_id",
            "dropoff_location_id", "passenger_count", "trip_distance", "fare_amount", "tip_amount",
            "tolls_amount", "total_amount"]

def add_trip_id(df):
    """Hash determinista: mismo viaje -> mismo trip_id en cualquier ejecución."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in KEY_COLS]
    return df.withColumn("trip_id", F.substring(F.sha2(F.concat_ws("|", *parts), 256), 1, 32))

def flag_duplicates(df):
    """Marca duplicados técnicos (no los elimina): rank > 1 se rechaza en Fase 5."""
    w = Window.partitionBy("trip_id").orderBy("pickup_datetime")
    return df.withColumn("duplicate_rank", F.row_number().over(w))

def add_derived_fields(df, cfg):
    r = cfg["rules"]
    airports = cfg["airport_zone_ids"]
    max_date = cfg["date_limits"]["max_pickup_date"]
    secs = F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")
    df = (df
        .withColumn("trip_duration_minutes", F.round(secs / 60, 2))
        .withColumn("average_speed_mph",
            F.when(F.col("trip_duration_minutes") > 0,
                   F.round(F.col("trip_distance") / (F.col("trip_duration_minutes") / 60), 2)))
        .withColumn("fare_per_mile",
            F.when(F.col("trip_distance") > 0, F.round(F.col("fare_amount") / F.col("trip_distance"), 2)))
        .withColumn("tip_percentage",
            F.when(F.col("fare_amount") > 0, F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2)))
        .withColumn("is_airport_trip", F.coalesce(
            F.col("pickup_location_id").isin(airports) | F.col("dropoff_location_id").isin(airports)
            | (F.col("airport_fee") > 0), F.lit(False)))
        .withColumn("processing_date", F.current_date()))
    rules = {
        "S_DISTANCE": F.col("trip_distance") <= r["min_distance"],
        "S_TOTAL_NONPOSITIVE": F.col("total_amount") <= 0,
        "S_FARE_NEGATIVE": F.col("fare_amount") < 0,
        "S_DURATION_NONPOSITIVE": F.col("trip_duration_minutes") <= 0,
        "S_DURATION_TOO_LONG": F.col("trip_duration_minutes") > r["max_trip_minutes"],
        "S_SPEED": F.col("average_speed_mph") > r["max_speed_mph"],
        "S_TIP_PCT": F.col("tip_percentage") > r["max_tip_pct"],
        "S_DATE_ORDER": F.col("pickup_datetime") > F.col("dropoff_datetime"),
        "S_FUTURE_PICKUP": F.col("pickup_datetime") > F.lit(max_date).cast("timestamp"),
    }
    flags = [F.when(cond, F.lit(name)) for name, cond in rules.items()]
    df = df.withColumn("suspicious_reasons", F.filter(F.array(*flags), lambda x: x.isNotNull()))
    return df.withColumn("is_suspicious_trip", F.size("suspicious_reasons") > 0)

def normalize_amounts(df):
    for c in AMOUNT_COLS:
        df = df.withColumn(c, F.round(F.col(c), 2).cast("decimal(12,2)"))
    return df

def transform_silver(df, cfg):
    df = add_trip_id(df)
    df = flag_duplicates(df)
    df = add_derived_fields(df, cfg)      # usa los importes originales (double) antes de normalizarlos
    df = normalize_amounts(df)
    return df.withColumn("quality_status", F.lit("PENDING_VALIDATION"))

def write_partitioned(df, path, n_files):
    (df.coalesce(n_files).write.mode("overwrite")
       .partitionBy("service_type", "year", "month")
       .parquet(Path(path).resolve().as_posix()))
# funciones de gold
# ---------- Fase 6: capa gold ----------
GOLD_TRIPS_COLS = ["trip_id", "service_type", "pickup_datetime", "dropoff_datetime", "trip_duration_minutes",
                   "trip_distance", "pickup_location_id", "dropoff_location_id", "payment_type",
                   "fare_amount", "tip_amount", "total_amount", "tip_percentage", "average_speed_mph",
                   "year", "month", "source_file"]

def build_gold_trips(silver_df):
    """Viajes limpios: solo quality_status = VALID (los sospechosos se quedan en silver)."""
    return silver_df.filter(F.col("quality_status") == "VALID").select(*GOLD_TRIPS_COLS)

def daily_quality_counts(df_rules):
    """Por día de recogida: filas totales y rechazadas (df_rules ya pasó por apply_rules)."""
    return (df_rules.withColumn("trip_date", F.to_date("pickup_datetime"))
            .groupBy("service_type", "trip_date")
            .agg(F.count("*").alias("total_records"),
                 F.sum(F.col("is_rejected").cast("int")).alias("rejected_records")))

def build_daily_revenue(gold_trips, daily_quality):
    daily = (gold_trips.withColumn("trip_date", F.to_date("pickup_datetime"))
        .groupBy("service_type", "trip_date").agg(
            F.count("*").alias("total_trips"),
            F.sum("total_amount").alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("average_fare"),
            F.round(F.avg("tip_amount"), 2).alias("average_tip"),
            F.round(F.avg("trip_distance"), 2).alias("average_trip_distance"),
            F.round(F.avg("trip_duration_minutes"), 2).alias("average_trip_duration")))
    q = (daily_quality.groupBy("service_type", "trip_date")
         .agg(F.sum("total_records").alias("total_records"), F.sum("rejected_records").alias("rejected_records"))
         .withColumn("quality_percentage",
                     F.round((F.col("total_records") - F.col("rejected_records")) / F.col("total_records") * 100, 2)))
    return (daily.join(q, ["service_type", "trip_date"], "left")
            .select("service_type", "trip_date", "total_trips", "total_revenue", "average_fare", "average_tip",
                    "average_trip_distance", "average_trip_duration", "rejected_records", "quality_percentage"))

def build_location_performance(gold_trips, silver_df):
    keys = ["service_type", "pickup_location_id", "dropoff_location_id"]
    perf = gold_trips.groupBy(*keys).agg(
        F.count("*").alias("total_trips"),
        F.sum("total_amount").alias("total_revenue"),
        F.round(F.avg("fare_amount"), 2).alias("average_fare"),
        F.round(F.avg("trip_distance"), 2).alias("average_distance"),
        F.round(F.avg("trip_duration_minutes"), 2).alias("average_duration"))
    susp = (silver_df.filter(F.col("quality_status") == "SUSPICIOUS").groupBy(*keys)
            .agg(F.count("*").alias("suspicious_trip_count")))
    return (perf.join(susp, keys, "left")          # ambos lados con la misma granularidad: la clave es única
            .withColumn("suspicious_trip_count", F.coalesce(F.col("suspicious_trip_count"), F.lit(0)))
            .select(*keys, "total_trips", "total_revenue", "average_fare", "average_distance",
                    "average_duration", "suspicious_trip_count"))

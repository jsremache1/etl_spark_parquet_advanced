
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

"""Bike Sharing : pipeline Bronze -> Silver (PySpark / S3).

Les formules de denormalisation suivent le Readme.txt de l'archive fournie.
Les codes saison suivent les dates observees (le README est incoherent).
Les heures absentes sont reconstruites a zero sous l'hypothese que les
comptages journaliers sont exhaustifs, apres validation de leur coherence.
"""
import sys
from pathlib import Path
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.spark_session import create_spark_session, SILVER_PATH  # noqa: E402
from data_clean.bronze_quality_checks import load_bronze, run_quality_checks  # noqa: E402


METRICS = ["cnt", "casual", "registered"]
CALENDAR = ["season", "yr", "mnth", "holiday", "weekday", "workingday"]
WEATHER = ["weathersit", "temp", "atemp", "hum", "windspeed"]
RENAME = {
    "instant": "record_id", "dteday": "date", "season": "season_code",
    "mnth": "month", "hr": "hour", "holiday": "is_holiday",
    "weekday": "weekday_code", "workingday": "is_working_day",
    "weathersit": "weather_code", "temp": "temperature_normalized",
    "atemp": "feels_like_temperature_normalized", "hum": "humidity_normalized",
    "windspeed": "wind_speed_normalized", "casual": "casual_rentals",
    "registered": "registered_rentals", "cnt": "total_rentals",
}
FINAL_WEATHER = [RENAME[c] for c in WEATHER]
FINAL_METRICS = [RENAME[c] for c in METRICS]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def reconstruct_missing_hours(spark, df_hour, df_day):
    """Complete la grille horaire sans inventer de mesures meteo."""
    calendar = df_day.select("dteday", *CALENDAR).crossJoin(
        spark.range(24).select(F.col("id").cast("int").alias("hr"))
    )
    missing = calendar.join(df_hour.select("dteday", "hr"),
                            ["dteday", "hr"], "left_anti")
    for col in METRICS:
        missing = missing.withColumn(col, F.lit(0).cast("int"))
    for col in ["instant"] + WEATHER:
        missing = missing.withColumn(
            col, F.lit(None).cast(df_hour.schema[col].dataType)
        )
    return df_hour.withColumn("is_imputed", F.lit(False)).unionByName(
        missing.withColumn("is_imputed", F.lit(True))
    )


def clean_weather(df):
    """Conserve les mesures brutes et neutralise uniquement l'humidite suspecte."""
    return (df.withColumn(
                "humidity_anomaly", F.coalesce(F.col("hum") == 0, F.lit(False))
            )
            .withColumn("humidity_pct", F.when(F.col("hum") != 0, F.col("hum") * 100))
            .withColumn("zero_wind", F.coalesce(F.col("windspeed") == 0, F.lit(False))))


def enrich_dataset(df, is_hourly=False):
    """Ajoute les dimensions reutilisables et les mesures denormalisees."""
    df = (df.withColumn("year", F.year("dteday"))
          .withColumn("month_name", F.date_format("dteday", "MMMM"))
          .withColumn("weekday_name", F.date_format("dteday", "EEEE"))
          .withColumn("season_name", F.when(F.col("season") == 1, "Winter")
                      .when(F.col("season") == 2, "Spring")
                      .when(F.col("season") == 3, "Summer")
                      .when(F.col("season") == 4, "Autumn"))
          .withColumn("day_type", F.when(F.col("workingday") == 1, "Working day")
                      .otherwise("Non-working day"))
          .withColumn("weather_label", F.when(F.col("weathersit") == 1, "Clear")
                      .when(F.col("weathersit") == 2, "Mist / Cloudy")
                      .when(F.col("weathersit") == 3, "Light rain / snow")
                      .when(F.col("weathersit") == 4, "Severe"))
          .withColumn("temperature_celsius", F.col("temp") * 41)
          .withColumn("feels_like_temperature_celsius", F.col("atemp") * 50)
          .withColumn("wind_speed", F.col("windspeed") * 67))
    # Intervalles fermes a droite, comme pd.cut dans l'EDA.
    df = df.withColumn(
                       "temperature_band",
                       F.when(F.col("temperature_celsius") <= 10, "0-10")
                       .when(F.col("temperature_celsius") <= 20, "10-20")
                       .when(F.col("temperature_celsius") <= 30, "20-30")
                       .when(F.col("temperature_celsius") <= 41, "30-41"))
    # Pas d'arrondi destructif : laisser l'affichage arrondir les mesures.
    if is_hourly:
        # Heure locale du dataset, sans conversion de fuseau horaire.
        df = df.withColumn("datetime", F.to_timestamp_ntz(F.concat(
            F.col("dteday").cast("string"), F.lit(" "),
            F.lpad(F.col("hr").cast("string"), 2, "0"), F.lit(":00:00"))))
    return df


def final_columns(is_hourly):
    return (["record_id", "date"] + (["datetime", "hour"] if is_hourly else []) + [
        "year", "month", "month_name", "season_code", "season_name",
        "weekday_code", "weekday_name", "is_holiday", "is_working_day", "day_type",
        "weather_code", "weather_label",
        "temperature_normalized", "temperature_celsius",
        "temperature_band", "feels_like_temperature_normalized",
        "feels_like_temperature_celsius",
        "humidity_normalized", "humidity_pct", "wind_speed_normalized", "wind_speed",
        "casual_rentals", "registered_rentals", "total_rentals",
        "humidity_anomaly", "zero_wind"
    ] + (["is_imputed"] if is_hourly else []))


def standardize_columns(df, is_hourly=False):
    """Renomme, type et ordonne le contrat de donnees Silver."""
    for old, new in RENAME.items():
        if old in df.columns:
            df = df.withColumnRenamed(old, new)
    return (df.withColumn("is_holiday", F.col("is_holiday").cast("boolean"))
            .withColumn("is_working_day", F.col("is_working_day").cast("boolean"))
            .drop("yr").select(*final_columns(is_hourly)))


def validate_silver(df_hour, df_day, report, bronze_totals):
    """Verifie le contrat final, les anomalies traitees et les totaux."""
    missing = report["consistency"]["warnings"]["missing_time_slots"]
    for name, df in [("hour", df_hour), ("day", df_day)]:
        hourly = name == "hour"
        keys = ["date", "hour"] if hourly else ["date"]
        expected = report["datasets"][name]
        require(df.columns == final_columns(hourly), f"{name}: colonnes inattendues")
        for col in (
            ["is_holiday", "is_working_day", "humidity_anomaly", "zero_wind"]
            + (["is_imputed"] if hourly else [])
        ):
            require(
                df.schema[col].dataType.simpleString() == "boolean",
                f"{name}: type {col} incorrect",
            )
        optional = ["record_id"] + FINAL_WEATHER + [
            "weather_label", "temperature_celsius", "temperature_band",
            "feels_like_temperature_celsius", "humidity_pct", "wind_speed"
        ]
        invalid = F.lit(False)
        for col in df.columns:
            if col not in optional:
                invalid = invalid | F.col(col).isNull()
        for col in FINAL_METRICS:
            invalid = invalid | (F.col(col) < 0)
        invalid = invalid | ~F.col("total_rentals").eqNullSafe(
            F.col("casual_rentals") + F.col("registered_rentals")
        )
        imputed = F.col("is_imputed") if hourly else F.lit(False)
        for col in optional:
            if col != "humidity_pct":
                invalid = invalid | (F.col(col).isNull() != imputed)
        invalid = invalid | ~F.col("humidity_anomaly").eqNullSafe(
            F.coalesce(F.col("humidity_normalized") == 0, F.lit(False))
        )
        invalid = invalid | ~F.col("zero_wind").eqNullSafe(
            F.coalesce(F.col("wind_speed_normalized") == 0, F.lit(False))
        )
        invalid = invalid | ~F.col("humidity_pct").eqNullSafe(
            F.when(
                F.col("humidity_normalized") != 0,
                F.col("humidity_normalized") * 100
            )
        )
        for raw, converted, factor in [
            ("temperature_normalized", "temperature_celsius", 41),
            ("feels_like_temperature_normalized", "feels_like_temperature_celsius", 50),
            ("wind_speed_normalized", "wind_speed", 67),
        ]:
            invalid = invalid | ~F.col(converted).eqNullSafe(F.col(raw) * factor)
        if hourly:
            invalid = (
                invalid | ~F.col("hour").between(0, 23)
                | (imputed & (F.col("total_rentals") != 0))
            )
        expressions = [F.count("*").alias("rows"),
                       F.count(F.when(invalid, 1)).alias("invalid_rows"),
                       F.count(F.when(F.col("humidity_anomaly"), 1))
                       .alias("humidity_anomalies"),
                       F.count(F.when(F.col("zero_wind"), 1)).alias("zero_wind"),
                       F.count(F.when(imputed, 1)).alias("imputed_rows")]
        expressions += [F.sum(RENAME[c]).alias(c) for c in METRICS]
        stats = df.agg(*expressions).first().asDict()
        require(
            stats["rows"] == expected["total_rows"] + (missing if hourly else 0),
            f"{name}: nombre de lignes incorrect",
        )
        require(
            df.select(*keys).distinct().count() == stats["rows"],
            f"{name}: doublons temporels"
        )
        require(stats["invalid_rows"] == 0, f"{name}: lignes invalides")
        require(
            stats["humidity_anomalies"] == expected["warnings"]["zero_humidity"],
            f"{name}: humidites suspectes",
        )
        require(
            stats["zero_wind"] == expected["information"]["zero_wind"],
            f"{name}: vents a zero modifies",
        )
        require(
            stats["imputed_rows"] == (missing if hourly else 0),
            f"{name}: reconstruction incorrecte",
        )
        for col in METRICS:
            require(stats[col] == bronze_totals[col], f"{name}: total {col} modifie")
        print(f"[VALIDATION] {name}: {stats}", flush=True)
    require(df_hour.groupBy("date").count().filter(F.col("count") != 24).count() == 0,
            "Couverture horaire incomplete")
    hourly_totals = df_hour.groupBy("date").agg(
        *[F.sum(c).alias("hour_" + c) for c in FINAL_METRICS]
    )
    comparison = df_day.select("date", *FINAL_METRICS).join(
        hourly_totals, "date", "full"
    )
    bad = F.lit(False)
    for col in FINAL_METRICS:
        bad = bad | ~F.col(col).eqNullSafe(F.col("hour_" + col))
    require(comparison.filter(bad).count() == 0, "Incoherence horaire/journaliere")
    print("[OK] Couverture complete, totaux preserves, aucune incoherence", flush=True)


def write_silver(df_hour, df_day):
    for name, df in [("hour", df_hour), ("day", df_day)]:
        path = f"{SILVER_PATH}/{name}"
        (df.coalesce(1).write.mode("overwrite")
         .option("compression", "snappy").parquet(path))
        print(f"[OUTPUT] {path}", flush=True)


def main():
    spark = create_spark_session("Bike-Sharing-Bronze-To-Silver")
    try:
        print("\n========== BRONZE TO SILVER ==========", flush=True)
        df_hour, df_day = load_bronze(spark)
        report = run_quality_checks(spark, df_hour, df_day)
        require(report["status"] != "FAIL", "Erreurs bloquantes dans Bronze")
        print(f"[QUALITY] {report['status']}", flush=True)
        totals = df_day.agg(*[F.sum(c).alias(c) for c in METRICS]).first().asDict()
        silver_hour = standardize_columns(enrich_dataset(clean_weather(
            reconstruct_missing_hours(spark, df_hour, df_day)), True), True).cache()
        silver_day = standardize_columns(enrich_dataset(clean_weather(df_day))).cache()
        print(
            "[CLEANING] Creneaux reconstruits :",
            report["consistency"]["warnings"]["missing_time_slots"],
            flush=True,
        )
        for name in ("hour", "day"):
            print(
                f"[CLEANING] {name}: humidites neutralisees = "
                f"{report['datasets'][name]['warnings']['zero_humidity']}; "
                "vents a zero conserves = "
                f"{report['datasets'][name]['information']['zero_wind']}",
                flush=True,
            )
        print(
            "[TRANSFORMATION] Renommage, typage, denormalisation et enrichissement",
            flush=True
        )
        validate_silver(silver_hour, silver_day, report, totals)
        df_hour.unpersist()
        df_day.unpersist()
        write_silver(silver_hour, silver_day)
        silver_hour.unpersist()
        silver_day.unpersist()
        print("\n========== VALIDATION PARQUET ==========", flush=True)
        stored_hour = spark.read.parquet(f"{SILVER_PATH}/hour")
        stored_day = spark.read.parquet(f"{SILVER_PATH}/day")
        validate_silver(stored_hour, stored_day, report, totals)
        stored_hour.printSchema()
        stored_day.printSchema()
        print("[SUCCESS] Pipeline Bronze to Silver termine", flush=True)
    finally:
        # Ne pas masquer l'erreur initiale si la JVM est deja arretee.
        try:
            spark.stop()
        except Exception as exc:
            print(f"[WARNING] Arret Spark: {exc}", flush=True)


if __name__ == "__main__":
    main()

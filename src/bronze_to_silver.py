
"""
Pipeline Bronze vers Silver — Bike Sharing Dataset.

- Validation des données Bronze
- Reconstruction des créneaux horaires absents
- Nettoyage des anomalies météorologiques
- Enrichissement des données
- Validation et stockage au format Parquet
"""

from pyspark.sql import functions as F

from spark_session import (
    create_spark_session,
    SILVER_PATH
)

from data_quality import (
    load_bronze,
    run_quality_checks
)


METRICS = ["cnt", "casual", "registered"]

CALENDAR_COLUMNS = [
    "season",
    "yr",
    "mnth",
    "holiday",
    "weekday",
    "workingday"
]

WEATHER_COLUMNS = [
    "weathersit",
    "temp",
    "atemp",
    "hum",
    "windspeed"
]


# ==========================================
# 1. Reconstruction des heures absentes
# ==========================================

def reconstruct_missing_hours(spark, df_hour, df_day):
    """Reconstruit les créneaux horaires absents."""

    calendar = (
        df_day.select("dteday", *CALENDAR_COLUMNS)
        .crossJoin(
            spark.range(24).select(
                F.col("id").cast("int").alias("hr")
            )
        )
    )

    # Identification des couples date/heure absents
    missing = calendar.join(
        df_hour.select("dteday", "hr"),
        ["dteday", "hr"],
        "left_anti"
    )

    # Reconstruction des nombres de locations
    for col in METRICS:
        missing = missing.withColumn(
            col, F.lit(0).cast("int")
        )

    # Les mesures météo et identifiants sont inconnus
    for col in ["instant"] + WEATHER_COLUMNS:
        missing = missing.withColumn(
            col,
            F.lit(None).cast(df_hour.schema[col].dataType)
        )

    # Indicateur de traçabilité
    missing = missing.withColumn(
        "is_imputed", F.lit(True)
    )

    original = df_hour.withColumn(
        "is_imputed", F.lit(False)
    )

    result = original.unionByName(missing)

    return result


# ==========================================
# 2. Nettoyage météorologique
# ==========================================

def clean_weather(df):
    """Neutralise les humidités suspectes."""

    df = df.withColumn(
        "humidity_anomaly",
        F.coalesce(F.col("hum") == 0, F.lit(False))
    )

    df = df.withColumn(
        "humidity_pct",
        F.when(
            F.col("humidity_anomaly"),
            F.lit(None).cast("double")
        ).otherwise(
            F.round(F.col("hum") * 100, 2)
        )
    )

    # Information supplémentaire sur le vent
    df = df.withColumn(
        "zero_wind",
        F.coalesce(
            F.col("windspeed") == 0,
            F.lit(False)
        )
    )

    return df


# ==========================================
# 3. Enrichissement des données
# ==========================================

def enrich_dataset(df, is_hourly=False):
    """Ajoute les dimensions analytiques."""

    # Année réelle
    df = df.withColumn(
        "year", F.year("dteday")
    )

    # Mois
    df = df.withColumn(
        "month_name",
        F.date_format("dteday", "MMMM")
    )

    # Jour de la semaine
    df = df.withColumn(
        "weekday_name",
        F.date_format("dteday", "EEEE")
    )

    # Type de journée
    df = df.withColumn(
        "day_type",
        F.when(
            F.col("workingday") == 1,
            "Working day"
        ).otherwise("Non-working day")
    )

    # Condition météorologique
    df = df.withColumn(
        "weather_label",
        F.when(F.col("weathersit") == 1, "Clear")
        .when(F.col("weathersit") == 2, "Mist / Cloudy")
        .when(F.col("weathersit") == 3, "Light rain / snow")
        .when(F.col("weathersit") == 4, "Severe")
    )

    # Température selon la convention du README
    # utilisée pendant notre EDA
    df = df.withColumn(
        "temperature_celsius",
        F.round(F.col("temp") * 41, 2)
    )

    # Catégorisation de la température
    df = df.withColumn(
        "temperature_band",
        F.when(
            F.col("temperature_celsius") <= 10,
            "0-10"
        ).when(
            F.col("temperature_celsius") <= 20,
            "10-20"
        ).when(
            F.col("temperature_celsius") <= 30,
            "20-30"
        ).when(
            F.col("temperature_celsius") <= 41,
            "30-41"
        )
    )

    # Parts des locations par catégorie d'utilisateur
    df = df.withColumn(
        "casual_share_pct",
        F.when(
            F.col("cnt") > 0,
            F.round(
                100.0 * F.col("casual") / F.col("cnt"),
                2
            )
        )
    )

    df = df.withColumn(
        "registered_share_pct",
        F.when(
            F.col("cnt") > 0,
            F.round(
                100.0 * F.col("registered") / F.col("cnt"),
                2
            )
        )
    )

    # Horodatage pour les données horaires
    if is_hourly:
        df = df.withColumn(
            "datetime",
            F.to_timestamp(
                F.concat(
                    F.col("dteday").cast("string"),
                    F.lit(" "),
                    F.lpad(
                        F.col("hr").cast("string"),
                        2,
                        "0"
                    ),
                    F.lit(":00:00")
                ),
                "yyyy-MM-dd HH:mm:ss"
            )
        )

    return df


# ==========================================
# 4. Validation Silver
# ==========================================

def require(condition, message):
    """Bloque le pipeline si un contrôle échoue."""

    if not condition:
        raise ValueError(message)


def validate_silver(df_hour, df_day, quality_report,
                    bronze_totals):
    """Vérifie les résultats des transformations."""

    expected_hour = quality_report["datasets"]["hour"]["total_rows"]
    expected_day = quality_report["datasets"]["day"]["total_rows"]

    expected_missing = quality_report["consistency"]["warnings"][
        "missing_time_slots"
    ]

    for name, df, keys, expected_rows in [
        (
            "hour",
            df_hour,
            ["dteday", "hr"],
            expected_hour + expected_missing
        ),
        (
            "day",
            df_day,
            ["dteday"],
            expected_day
        )
    ]:

        mandatory = CALENDAR_COLUMNS + METRICS + keys

        invalid = F.lit(False)

        for col in mandatory:
            invalid = invalid | F.col(col).isNull()

        invalid = (
            invalid |
            (F.col("cnt") < 0) |
            (F.col("casual") < 0) |
            (F.col("registered") < 0) |
            ~F.col("cnt").eqNullSafe(
                F.col("casual") + F.col("registered")
            )
        )

        # Contrôle de la cohérence des humidités nettoyées
        expected_humidity = F.when(
            F.col("humidity_anomaly"),
            F.lit(None).cast("double")
        ).otherwise(
            F.round(F.col("hum") * 100, 2)
        )

        invalid = invalid | (
            ~F.col("humidity_pct").eqNullSafe(
                expected_humidity
            )
        )

        expected_flag = F.coalesce(
            F.col("hum") == 0,
            F.lit(False)
        )

        invalid = invalid | (
            ~F.col("humidity_anomaly").eqNullSafe(
                expected_flag
            )
        )

        # Contrôle des valeurs NULL autorisées
        if name == "hour":

            invalid = (
                invalid |
                F.col("is_imputed").isNull() |
                F.col("datetime").isNull() |
                ~F.col("hr").between(0, 23)
            )

            for col in ["instant"] + WEATHER_COLUMNS:

                invalid = invalid | (
                    F.col("is_imputed") &
                    F.col(col).isNotNull()
                ) | (
                    ~F.col("is_imputed") &
                    F.col(col).isNull()
                )

            invalid = invalid | (
                F.col("is_imputed") &
                (F.col("cnt") != 0)
            )

        else:
            for col in ["instant"] + WEATHER_COLUMNS:
                invalid = invalid | F.col(col).isNull()

        expressions = [
            F.count("*").alias("rows"),

            F.countDistinct(
                F.struct(*keys)
            ).alias("distinct_keys"),

            F.count(
                F.when(invalid, 1)
            ).alias("invalid_rows"),

            F.count(
                F.when(F.col("humidity_anomaly"), 1)
            ).alias("humidity_anomalies"),

            *[
                F.sum(col).alias(col)
                for col in METRICS
            ]
        ]

        if name == "hour":
            expressions.append(
                F.count(
                    F.when(F.col("is_imputed"), 1)
                ).alias("imputed_rows")
            )

        stats = df.agg(*expressions).first().asDict()

        require(
            stats["rows"] == expected_rows,
            f"{name}: nombre de lignes incorrect"
        )

        require(
            stats["rows"] == stats["distinct_keys"],
            f"{name}: doublons temporels détectés"
        )

        require(
            stats["invalid_rows"] == 0,
            f"{name}: lignes invalides détectées"
        )

        for col in METRICS:
            require(
                stats[col] == bronze_totals[col],
                f"{name}: total {col} modifié"
            )

        require(
            stats["humidity_anomalies"] ==
            quality_report["datasets"][name]["warnings"]["zero_humidity"],
            f"{name}: nombre d'humidités suspectes incorrect"
        )

        if name == "hour":
            require(
                stats["imputed_rows"] == expected_missing,
                "Nombre de créneaux reconstruits incorrect"
            )

        print(f"[VALIDATION] {name}: {stats}")

    # Vérification des 24 heures pour chaque journée
    incomplete_days = (
        df_hour.groupBy("dteday")
        .count()
        .filter(F.col("count") != 24)
        .count()
    )

    require(
        incomplete_days == 0,
        "La couverture horaire est incomplète"
    )

    # Cohérence entre les deux datasets
    hour_agg = df_hour.groupBy("dteday").agg(
        *[
            F.sum(col).alias("hour_" + col)
            for col in METRICS
        ]
    )

    comparison = df_day.select(
        "dteday", *METRICS
    ).join(
        hour_agg,
        "dteday",
        "full"
    )

    condition = F.lit(False)

    for col in METRICS:
        condition = condition | (
            ~F.col(col).eqNullSafe(
                F.col("hour_" + col)
            )
        )

    inconsistent_days = comparison.filter(
        condition
    ).count()

    require(
        inconsistent_days == 0,
        "Incohérences horaires/journalières détectées"
    )

    print("[OK] Couverture horaire complète")
    print("[OK] Aucun jour incohérent")
    print("[OK] Totaux de locations préservés")


# ==========================================
# 5. Écriture Parquet
# ==========================================

def write_silver(df_hour, df_day):
    """Stocke les datasets Silver sur S3."""

    hour_path = f"{SILVER_PATH}/hour"
    day_path = f"{SILVER_PATH}/day"

    df_hour.coalesce(1).write \
        .mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(hour_path)

    df_day.coalesce(1).write \
        .mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(day_path)

    print(f"[OUTPUT] {hour_path}")
    print(f"[OUTPUT] {day_path}")


# ==========================================
# 6. Orchestration du pipeline
# ==========================================

def main():

    spark = create_spark_session(
        "Bike-Sharing-Bronze-To-Silver"
    )

    try:

        print("\n========== BRONZE TO SILVER ==========")

        # Lecture Bronze
        df_hour, df_day = load_bronze(spark)

        print("[OK] Données Bronze chargées")

        # Contrôles qualité
        report = run_quality_checks(
            spark, df_hour, df_day
        )

        require(
            report["status"] != "FAIL",
            "Les données Bronze présentent des erreurs bloquantes"
        )

        print(f"[QUALITY] {report['status']}")

        bronze_totals = df_day.agg(
            *[
                F.sum(col).alias(col)
                for col in METRICS
            ]
        ).first().asDict()

        # Reconstruction temporelle
        silver_hour = reconstruct_missing_hours(
            spark, df_hour, df_day
        )

        print(
            "[CLEANING] Créneaux reconstruits :",
            report["consistency"]["warnings"]["missing_time_slots"]
        )

        # Nettoyage météorologique
        silver_hour = clean_weather(silver_hour)
        silver_day = clean_weather(df_day)

        for name in ["hour", "day"]:
            print(
                f"[CLEANING] {name} - humidités suspectes :",
                report["datasets"][name]["warnings"]["zero_humidity"]
            )

            print(
                f"[CLEANING] {name} - vents à zéro conservés :",
                report["datasets"][name]["information"]["zero_wind"]
            )

        # Enrichissement
        silver_hour = enrich_dataset(
            silver_hour, is_hourly=True
        ).cache()

        silver_day = enrich_dataset(
            silver_day
        ).cache()

        print("[TRANSFORMATION] Données enrichies")

        # Validation avant écriture
        validate_silver(
            silver_hour,
            silver_day,
            report,
            bronze_totals
        )

        # Libération du cache Bronze
        df_hour.unpersist()
        df_day.unpersist()

        # Écriture Silver
        write_silver(silver_hour, silver_day)

        # Libération des caches Silver
        silver_hour.unpersist()
        silver_day.unpersist()

        # Vérification des fichiers réellement stockés
        stored_hour = spark.read.parquet(
            f"{SILVER_PATH}/hour"
        )

        stored_day = spark.read.parquet(
            f"{SILVER_PATH}/day"
        )

        print("\n========== VALIDATION PARQUET ==========")

        validate_silver(
            stored_hour,
            stored_day,
            report,
            bronze_totals
        )

        print("\n[SUCCESS] Pipeline Bronze to Silver terminé")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

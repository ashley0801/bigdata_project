"""
Contrôles automatisés de qualité des données Bronze.
Bike Sharing Dataset.
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

# Ajout du dossier src au chemin de recherche Python
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.schemas import DAY_SCHEMA, HOUR_SCHEMA  # noqa: E402
from config.spark_session import BRONZE_PATH, create_spark_session  # noqa: E402

METRICS = ["cnt", "casual", "registered"]

BOUNDS = {
    "temp": (0, 1),
    "atemp": (0, 1),
    "hum": (0, 1),
    "windspeed": (0, 1),
    "season": (1, 4),
    "weathersit": (1, 4),
    "mnth": (1, 12),
    "weekday": (0, 6),
    "yr": (0, 1),
    "holiday": (0, 1),
    "workingday": (0, 1)
}


def load_bronze(spark):
    """Lecture des datasets Bronze avec schémas explicites."""

    def read_csv(filename, schema):
        return (
            spark.read
            .option("header", True)
            .option("enforceSchema", False)
            .option("mode", "FAILFAST")
            .option("dateFormat", "yyyy-MM-dd")
            .schema(schema)
            .csv(f"{BRONZE_PATH}/{filename}")
            .cache()
        )

    df_hour = read_csv("hour.csv", HOUR_SCHEMA)
    df_day = read_csv("day.csv", DAY_SCHEMA)

    return df_hour, df_day


def count_condition(condition, name):
    """Compte les lignes répondant à une condition."""

    return F.count(
        F.when(condition, 1)
    ).alias(name)


def check_dataset(df, name):
    """Contrôles individuels d'un dataset."""

    is_hourly = name == "hour.csv"

    keys = ["dteday", "hr"] if is_hourly else ["dteday"]

    bounds = BOUNDS.copy()

    if is_hourly:
        bounds["hr"] = (0, 23)

    # Regroupement des contrôles dans une seule agrégation
    expressions = [
        F.count("*").alias("total_rows"),

        F.countDistinct(
            F.struct(*df.columns)
        ).alias("distinct_rows"),

        F.countDistinct(
            F.struct("instant")
        ).alias("distinct_ids"),

        F.countDistinct(
            F.struct(*keys)
        ).alias("distinct_keys"),

        count_condition(
            ~F.col("cnt").eqNullSafe(
                F.col("casual") + F.col("registered")
            ),
            "inconsistent_totals"
        ),

        count_condition(
            (F.col("cnt") < 0) |
            (F.col("casual") < 0) |
            (F.col("registered") < 0),
            "negative_rentals"
        ),

        count_condition(
            F.col("hum") == 0,
            "zero_humidity"
        ),

        count_condition(
            F.col("windspeed") == 0,
            "zero_wind"
        ),

        count_condition(
            (F.year("dteday") != F.col("yr") + 2011) |
            (F.month("dteday") != F.col("mnth")) |
            (F.dayofweek("dteday") - 1 != F.col("weekday")),
            "inconsistent_calendar"
        ),

        count_condition(
            F.col("workingday") != F.when(
                (F.col("holiday") == 1) |
                F.col("weekday").isin(0, 6),
                0
            ).otherwise(1),
            "inconsistent_workingday"
        )
    ]

    # Valeurs NULL
    for col in df.columns:
        expressions.append(
            count_condition(
                F.col(col).isNull(),
                f"null_{col}"
            )
        )

    # Contrôle des bornes
    for col, (lo, hi) in bounds.items():
        expressions.append(
            count_condition(
                F.col(col).isNull() |
                ~F.col(col).between(lo, hi),
                f"out_of_bounds_{col}"
            )
        )

    stats = df.agg(*expressions).first().asDict()

    total = stats["total_rows"]

    # Anomalies bloquantes
    errors = {
        "empty_dataset": int(total == 0),

        "duplicate_rows":
            total - stats["distinct_rows"],

        "duplicate_ids":
            total - stats["distinct_ids"],

        "duplicate_time_keys":
            total - stats["distinct_keys"],

        "inconsistent_totals":
            stats["inconsistent_totals"],

        "negative_rentals":
            stats["negative_rentals"],

        "inconsistent_calendar":
            stats["inconsistent_calendar"],

        "inconsistent_workingday":
            stats["inconsistent_workingday"]
    }

    errors.update({
        key: value
        for key, value in stats.items()
        if key.startswith("null_")
        or key.startswith("out_of_bounds_")
    })

    # Anomalies non bloquantes
    warnings = {
        "zero_humidity": stats["zero_humidity"]
    }

    # Indicateurs informatifs
    information = {
        "zero_wind": stats["zero_wind"]
    }

    if any(errors.values()):
        status = "FAIL"

    elif any(warnings.values()):
        status = "PASS_WITH_WARNINGS"

    else:
        status = "PASS"

    return {
        "dataset": name,
        "total_rows": total,
        "errors": errors,
        "warnings": warnings,
        "information": information,
        "status": status
    }


def check_consistency(spark, df_hour, df_day):
    """Contrôles de couverture et de cohérence entre datasets."""

    # Grille horaire théorique
    calendar = (
        df_day.select("dteday")
        .distinct()
        .crossJoin(
            spark.range(24).select(
                F.col("id").cast("int").alias("hr")
            )
        )
    )

    # Créneaux absents
    missing = calendar.join(
        df_hour.select("dteday", "hr").distinct(),
        ["dteday", "hr"],
        "left_anti"
    )

    missing_stats = missing.agg(
        F.count("*").alias("missing_time_slots"),
        F.countDistinct("dteday").alias("affected_days")
    ).first().asDict()

    # Agrégation horaire par journée
    hour_agg = df_hour.groupBy("dteday").agg(
        *[
            F.sum(col).alias(f"hour_{col}")
            for col in METRICS
        ]
    )

    # Comparaison avec les données journalières
    comparison = df_day.select(
        "dteday", *METRICS
    ).join(
        hour_agg,
        "dteday",
        "full"
    )

    condition = (
        ~F.col("cnt").eqNullSafe(F.col("hour_cnt")) |
        ~F.col("casual").eqNullSafe(F.col("hour_casual")) |
        ~F.col("registered").eqNullSafe(F.col("hour_registered"))
    )

    # Vérification de la couverture journalière attendue
    day_stats = df_day.agg(
        F.countDistinct("dteday").alias("distinct_days"),
        F.min("dteday").alias("first_date"),
        F.max("dteday").alias("last_date")
    ).first()

    expected_days = 731

    errors = {
        "inconsistent_days": comparison.filter(condition).count(),

        "invalid_daily_coverage": int(
            day_stats["distinct_days"] != expected_days
            or str(day_stats["first_date"]) != "2011-01-01"
            or str(day_stats["last_date"]) != "2012-12-31"
        )
    }

    warnings = {
        "missing_time_slots":
            missing_stats["missing_time_slots"]
    }

    information = {
        "expected_daily_slots": expected_days,
        "expected_hourly_slots": expected_days * 24,
        "affected_days": missing_stats["affected_days"]
    }

    if any(errors.values()):
        status = "FAIL"

    elif any(warnings.values()):
        status = "PASS_WITH_WARNINGS"

    else:
        status = "PASS"

    return {
        "errors": errors,
        "warnings": warnings,
        "information": information,
        "status": status
    }


def run_quality_checks(spark, df_hour, df_day):
    """Exécution de tous les contrôles qualité."""

    hour_report = check_dataset(df_hour, "hour.csv")

    day_report = check_dataset(df_day, "day.csv")

    consistency_report = check_consistency(
        spark, df_hour, df_day
    )

    statuses = [
        hour_report["status"],
        day_report["status"],
        consistency_report["status"]
    ]

    if "FAIL" in statuses:
        status = "FAIL"

    elif "PASS_WITH_WARNINGS" in statuses:
        status = "PASS_WITH_WARNINGS"

    else:
        status = "PASS"

    return {
        "execution_date": datetime.now(
            timezone.utc
        ).isoformat(),

        "source": BRONZE_PATH,

        "datasets": {
            "hour": hour_report,
            "day": day_report
        },

        "consistency": consistency_report,

        "status": status
    }


def main():
    """Point d'entrée du script."""

    spark = create_spark_session("Bike-Sharing-Data-Quality")

    spark.sparkContext.setLogLevel("WARN")

    try:
        df_hour, df_day = load_bronze(spark)

        report = run_quality_checks(
            spark, df_hour, df_day
        )

        # Affichage du rapport dans le terminal
        print(json.dumps(report, indent=4))

        # Sauvegarde locale du rapport
        project_root = Path(__file__).resolve().parents[2]

        quality_dir = project_root / "quality"
        quality_dir.mkdir(exist_ok=True)

        report_path = quality_dir / "bronze_quality_report.json"

        with report_path.open("w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        print(f"\nRapport généré : {report_path}")
        print(f"Statut final : {report['status']}")

        if report["status"] == "FAIL":
            raise SystemExit(1)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

# Validation automatique de la qualité et de la cohérence des datasets Gold

import sys
from pathlib import Path
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.spark_session import create_spark_session, BUCKET, SILVER_PATH, GOLD_PATH  # noqa: E402

spark = create_spark_session("Bike-Sharing-Gold-Validation")
results = []


# Enregistrement du résultat de chaque test
def check(name, condition):
    success = bool(condition)
    results.append(success)
    print(f"[{'OK' if success else 'ECHEC'}] {name}")


# Vérification de l'unicité des clés
def check_uniqueness(name, df, columns):
    check(
        f"{name} : absence de doublons",
        df.count() == df.select(*columns).distinct().count()
    )


# Vérification de la conservation des observations et des locations
def check_totals(name, df, source):
    gold = df.agg(
        F.sum("observations").alias("observations"),
        F.sum("total_rentals").alias("rentals")
    ).first()

    silver = source.agg(
        F.count("*").alias("observations"),
        F.sum("total_rentals").alias("rentals")
    ).first()

    check(
        f"{name} : conservation des observations",
        gold.observations == silver.observations
    )
    check(
        f"{name} : conservation des locations",
        gold.rentals == silver.rentals
    )


# Vérification des moyennes
def check_average(name, df, avg_column):
    expected = F.col("total_rentals") / F.col("observations")

    invalid = df.filter(
        F.col(avg_column).isNull() |
        (F.abs(F.col(avg_column) - expected) > 0.005001)
    ).count()

    check(f"{name} : exactitude des moyennes", invalid == 0)


# Vérification des statistiques descriptives
def check_statistics(name, df, avg_column, min_column, max_column, std_column):
    invalid = df.filter(
        F.col(min_column).isNull() |
        F.col(max_column).isNull() |
        (F.col(min_column) < 0) |
        (F.col(min_column) > F.col(avg_column)) |
        (F.col(avg_column) > F.col(max_column)) |
        (F.col(std_column) < 0) |
        ((F.col("observations") > 1) & F.col(std_column).isNull())
    ).count()

    check(
        f"{name} : cohérence des statistiques descriptives",
        invalid == 0
    )


# Vérification des classements
def check_rank(name, df, avg_column, partitions=None):
    if partitions:
        window = Window.partitionBy(*partitions).orderBy(
            F.col(avg_column).desc()
        )
    else:
        window = Window.orderBy(F.col(avg_column).desc())

    invalid = df.withColumn(
        "expected_rank", F.dense_rank().over(window)
    ).filter(
        ~F.col("demand_rank").eqNullSafe(F.col("expected_rank"))
    ).count()

    check(f"{name} : exactitude du classement", invalid == 0)


# Vérification des locations par type d'utilisateur
def check_user_totals(name, df, source):
    gold = df.agg(
        F.sum("total_registered").alias("registered"),
        F.sum("total_casual").alias("casual")
    ).first()

    silver = source.agg(
        F.sum("registered_rentals").alias("registered"),
        F.sum("casual_rentals").alias("casual")
    ).first()

    check(
        f"{name} : conservation des locations des abonnés",
        gold.registered == silver.registered
    )
    check(
        f"{name} : conservation des locations des non-abonnés",
        gold.casual == silver.casual
    )

    expected = F.col("total_registered") + F.col("total_casual")

    check(
        f"{name} : abonnés + non-abonnés = total",
        df.filter(
            ~F.col("total_rentals").eqNullSafe(expected)
        ).count() == 0
    )


try:
    print("\n=== VALIDATION DE LA COUCHE GOLD ===")
    print("Namespace :", BUCKET)
    print("Date et heure :", datetime.now().astimezone().isoformat())
    print("Version Spark :", spark.version)

    # Lecture des données Silver de référence
    df_hour = spark.read.parquet(f"{SILVER_PATH}/hour").cache()
    df_day = spark.read.parquet(f"{SILVER_PATH}/day").cache()

    hour_count = df_hour.count()
    day_count = df_day.count()
    imputed_count = df_hour.filter("is_imputed = true").count()

    print("\n=== SOURCES SILVER ===")
    print("Observations horaires :", hour_count)
    print("Observations journalières :", day_count)
    print("Heures reconstruites :", imputed_count)

    check("Silver : 731 journées", day_count == 731)
    check("Silver : 17544 heures", hour_count == 17544)
    check("Silver : 165 heures reconstruites", imputed_count == 165)

    # Lecture des sept datasets Gold enregistrés sur S3
    names = [
        "demand_by_hour", "demand_by_season", "demand_by_month",
        "demand_by_weather", "user_behavior", "weather_analysis",
        "user_type_analysis"
    ]

    datasets = {}

    print("\n=== VALIDATION GENERALE ===")

    for name in names:
        df = spark.read.parquet(f"{GOLD_PATH}/{name}").cache()
        datasets[name] = df

        check(
            f"{name} : lecture S3 et dataset non vide",
            df.count() > 0
        )

        check(
            f"{name} : observations positives",
            df.filter(
                F.col("observations").isNull() |
                (F.col("observations") <= 0)
            ).count() == 0
        )

        check(
            f"{name} : locations valides",
            df.filter(
                F.col("total_rentals").isNull() |
                (F.col("total_rentals") < 0)
            ).count() == 0
        )

    # 1. Validation de la demande horaire
    print("\n=== 1. DEMANDE HORAIRE ===")

    df = datasets["demand_by_hour"]

    actual_hours = {r.hour for r in df.select("hour").collect()}

    check("Présence des 24 heures", actual_hours == set(range(24)))
    check_uniqueness("Demande horaire", df, ["hour"])
    check_totals("Demande horaire", df, df_hour)
    check_average("Demande horaire", df, "avg_rentals")

    check_statistics(
        "Demande horaire", df, "avg_rentals",
        "min_rentals", "max_rentals", "std_rentals"
    )

    check_rank("Demande horaire", df, "avg_rentals")

    # 2. Validation de la demande saisonnière
    print("\n=== 2. DEMANDE SAISONNIERE ===")

    df = datasets["demand_by_season"]

    actual_seasons = {
        r.season_code for r in df.select("season_code").collect()
    }

    check("Présence des quatre saisons", actual_seasons == {1, 2, 3, 4})
    check_uniqueness("Demande saisonnière", df, ["season_code"])
    check_totals("Demande saisonnière", df, df_day)
    check_average("Demande saisonnière", df, "avg_daily_rentals")

    check_statistics(
        "Demande saisonnière", df, "avg_daily_rentals",
        "min_daily_rentals", "max_daily_rentals", "std_daily_rentals"
    )

    check_user_totals("Demande saisonnière", df, df_day)
    check_rank("Demande saisonnière", df, "avg_daily_rentals")

    # 3. Validation de la demande mensuelle
    print("\n=== 3. DEMANDE MENSUELLE ===")

    df = datasets["demand_by_month"]

    expected_months = {
        (year, month)
        for year in [2011, 2012]
        for month in range(1, 13)
    }

    actual_months = {
        (r.year, r.month)
        for r in df.select("year", "month").collect()
    }

    check("Présence des 24 mois", actual_months == expected_months)
    check_uniqueness("Demande mensuelle", df, ["year", "month"])
    check_totals("Demande mensuelle", df, df_day)
    check_average("Demande mensuelle", df, "avg_daily_rentals")

    check_statistics(
        "Demande mensuelle", df, "avg_daily_rentals",
        "min_daily_rentals", "max_daily_rentals", "std_daily_rentals"
    )

    check_user_totals("Demande mensuelle", df, df_day)
    check_rank("Demande mensuelle", df, "avg_daily_rentals")

    # Vérification des comparaisons mensuelles et annuelles
    monthly_window = Window.orderBy("year", "month")
    yearly_window = Window.partitionBy("month").orderBy("year")

    comparison = df.withColumn(
        "expected_previous_month",
        F.lag("total_rentals").over(monthly_window)
    ).withColumn(
        "expected_previous_year",
        F.lag("total_rentals").over(yearly_window)
    )

    check(
        "Exactitude du mois précédent",
        comparison.filter(
            ~F.col("previous_month_rentals").eqNullSafe(
                F.col("expected_previous_month")
            )
        ).count() == 0
    )

    check(
        "Exactitude du même mois de l'année précédente",
        comparison.filter(
            ~F.col("previous_year_rentals").eqNullSafe(
                F.col("expected_previous_year")
            )
        ).count() == 0
    )

    growth_tests = [
        ("Croissance mensuelle", "expected_previous_month",
         "monthly_growth_pct"),
        ("Croissance annuelle", "expected_previous_year",
         "yearly_growth_pct")
    ]

    for name, previous, growth in growth_tests:
        expected = F.when(
            F.col(previous).isNotNull() & (F.col(previous) != 0),
            F.round(
                100.0 * (F.col("total_rentals") - F.col(previous))
                / F.col(previous), 2
            )
        )

        check(
            f"{name} : exactitude du calcul",
            comparison.filter(
                ~F.col(growth).eqNullSafe(expected)
            ).count() == 0
        )

    # 4. Validation de la météo journalière
    print("\n=== 4. CONDITIONS METEOROLOGIQUES JOURNALIERES ===")

    df = datasets["demand_by_weather"]

    weather_day = df_day.filter(
        "weather_code IS NOT NULL AND weather_label IS NOT NULL"
    )

    actual_weather = {
        r.weather_code for r in df.select("weather_code").collect()
    }

    expected_weather = {
        r.weather_code
        for r in weather_day.select("weather_code").distinct().collect()
    }

    check(
        "Présence des catégories météorologiques",
        actual_weather == expected_weather
    )

    check_uniqueness("Météo journalière", df, ["weather_code"])
    check_totals("Météo journalière", df, weather_day)
    check_average("Météo journalière", df, "avg_daily_rentals")

    check_statistics(
        "Météo journalière", df, "avg_daily_rentals",
        "min_daily_rentals", "max_daily_rentals", "std_daily_rentals"
    )

    check_user_totals("Météo journalière", df, weather_day)
    check_rank("Météo journalière", df, "avg_daily_rentals")

    # 5. Validation du comportement des utilisateurs
    print("\n=== 5. COMPORTEMENT DES UTILISATEURS ===")

    df = datasets["user_behavior"]

    check_uniqueness(
        "Comportement", df,
        ["hour", "weekday_code", "is_working_day", "is_holiday"]
    )

    check_totals("Comportement", df, df_hour)
    check_average("Comportement", df, "avg_rentals")

    check_statistics(
        "Comportement", df, "avg_rentals",
        "min_rentals", "max_rentals", "std_rentals"
    )

    check_rank(
        "Comportement", df, "avg_rentals",
        ["weekday_code", "is_working_day", "is_holiday"]
    )

    check(
        "Présence des sept jours de la semaine",
        df.select("weekday_code").distinct().count() == 7
    )

    check(
        "Présence des jours travaillés et non travaillés",
        df.select("is_working_day").distinct().count() == 2
    )

    # 6. Validation des facteurs météorologiques
    print("\n=== 6. TEMPERATURE, HUMIDITE ET VENT ===")

    df = datasets["weather_analysis"]

    actual_factors = {
        r.weather_factor
        for r in df.select("weather_factor").distinct().collect()
    }

    check(
        "Présence des trois facteurs météorologiques",
        actual_factors == {"temperature", "humidity", "wind_speed"}
    )

    check_uniqueness(
        "Facteurs météorologiques", df,
        ["weather_factor", "range_start", "range_end"]
    )

    check(
        "Validité des intervalles météorologiques",
        df.filter(
            F.col("range_start").isNull() |
            F.col("range_end").isNull() |
            (F.col("range_start") < 0) |
            (F.col("range_start") >= F.col("range_end"))
        ).count() == 0
    )

    weather_sources = {
        "temperature": df_hour.filter(
            "temperature_celsius IS NOT NULL "
            "AND temperature_band IS NOT NULL"
        ),
        "humidity": df_hour.filter("humidity_pct IS NOT NULL"),
        "wind_speed": df_hour.filter("wind_speed IS NOT NULL")
    }

    for factor, source in weather_sources.items():
        factor_df = df.filter(F.col("weather_factor") == factor)
        check_totals(factor, factor_df, source)

    check_average("Facteurs météorologiques", df, "avg_rentals")

    check_statistics(
        "Facteurs météorologiques", df, "avg_rentals",
        "min_rentals", "max_rentals", "std_rentals"
    )

    check_rank(
        "Facteurs météorologiques", df,
        "avg_rentals", ["weather_factor"]
    )

    # 7. Validation des types d'utilisateurs
    print("\n=== 7. ABONNES ET NON-ABONNES ===")

    df = datasets["user_type_analysis"]

    check_uniqueness(
        "Types d'utilisateurs", df,
        ["hour", "season_code", "is_working_day"]
    )

    check_totals("Types d'utilisateurs", df, df_hour)
    check_user_totals("Types d'utilisateurs", df, df_hour)
    check_average("Types d'utilisateurs", df, "avg_rentals")

    average_tests = [
        ("total_registered", "avg_registered"),
        ("total_casual", "avg_casual")
    ]

    for total, avg in average_tests:
        expected = F.col(total) / F.col("observations")

        check(
            f"Exactitude de {avg}",
            df.filter(
                F.col(avg).isNull() |
                (F.abs(F.col(avg) - expected) > 0.005001)
            ).count() == 0
        )

    positive = df.filter("total_rentals > 0")

    check(
        "Pourcentages compris entre 0 et 100",
        positive.filter(
            F.col("registered_percentage").isNull() |
            F.col("casual_percentage").isNull() |
            ~F.col("registered_percentage").between(0, 100) |
            ~F.col("casual_percentage").between(0, 100)
        ).count() == 0
    )

    percentage_sum = (
        F.col("registered_percentage") + F.col("casual_percentage")
    )

    check(
        "Somme des pourcentages égale à 100 %",
        positive.filter(
            F.abs(percentage_sum - 100) > 0.02
        ).count() == 0
    )

    percentage_tests = [
        ("total_registered", "registered_percentage"),
        ("total_casual", "casual_percentage")
    ]

    for total, percentage in percentage_tests:
        expected = F.round(
            100.0 * F.col(total) / F.col("total_rentals"), 2
        )

        check(
            f"Exactitude de {percentage}",
            positive.filter(
                ~F.col(percentage).eqNullSafe(expected)
            ).count() == 0
        )

    check(
        "Pourcentages NULL en l'absence de locations",
        df.filter(
            (F.col("total_rentals") == 0) &
            (
                F.col("registered_percentage").isNotNull() |
                F.col("casual_percentage").isNotNull()
            )
        ).count() == 0
    )

    print("\n=== RESULTATS DE LA VALIDATION GOLD ===")
    print("Namespace :", BUCKET)
    print("Date et heure :", datetime.now().astimezone().isoformat())
    print("Datasets contrôlés :", len(datasets))
    print("Nombre total de tests :", len(results))
    print("Tests réussis :", sum(results))
    print("Tests échoués :", len(results) - sum(results))

    if not all(results):
        raise AssertionError("Certains tests Gold ont échoué")

    print("[SUCCESS] Tous les tests de validation Gold sont réussis")

finally:
    spark.stop()
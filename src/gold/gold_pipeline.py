# Pipeline principal de la couche Gold à partir des données nettoyées de Silver

import sys
from pathlib import Path
from datetime import datetime

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.spark_session import create_spark_session, BUCKET, SILVER_PATH, GOLD_PATH  # noqa: E402
from gold.queries.demand_by_hour import demand_by_hour  # noqa: E402
from gold.queries.demand_by_season import demand_by_season, demand_by_month  # noqa: E402
from gold.queries.user_behavior import user_behavior  # noqa: E402
from gold.queries.weather_analysis import weather_analysis  # noqa: E402
from gold.queries.user_type_analysis import user_type_analysis  # noqa: E402
from gold.queries.demand_by_weather import demand_by_weather  # noqa: E402

spark = create_spark_session("Bike-Sharing-Gold")

try:
    print("\n=== PIPELINE SILVER TO GOLD ===")
    print("Namespace :", BUCKET)
    print("Date et heure :", datetime.now().astimezone().isoformat())
    print("Version Spark :", spark.version)

    df_hour = spark.read.parquet(f"{SILVER_PATH}/hour").cache()
    df_day = spark.read.parquet(f"{SILVER_PATH}/day").cache()

    print("\n=== SOURCES SILVER ===")
    print("Source horaire :", f"{SILVER_PATH}/hour")
    print("Source journalière :", f"{SILVER_PATH}/day")
    print("Nombre d'observations horaires :", df_hour.count())
    print("Nombre d'observations journalières :", df_day.count())
    print("Nombre d'heures reconstruites :", df_hour.filter("is_imputed = true").count())

    df_hour.createOrReplaceTempView("bike_hour")
    df_day.createOrReplaceTempView("bike_day")

    datasets = {
        "demand_by_hour": demand_by_hour(spark),
        "demand_by_season": demand_by_season(spark),
        "demand_by_month": demand_by_month(spark),
        "user_behavior": user_behavior(spark),
        "weather_analysis": weather_analysis(spark),
        "user_type_analysis": user_type_analysis(spark),
        "demand_by_weather": demand_by_weather(spark)
    }

    for name, df in datasets.items():
        print(f"\n=== {name} ===")
        df.show(50, truncate=False)

        output_path = f"{GOLD_PATH}/{name}"
        df.write.mode("overwrite").option("compression", "snappy").parquet(output_path)

        print("Dataset enregistré :", output_path)

    df_hour.unpersist()
    df_day.unpersist()

    print("\n=== PIPELINE GOLD TERMINE ===")
    print("Namespace :", BUCKET)
    print("Date et heure :", datetime.now().astimezone().isoformat())
    print("Nombre de datasets Gold :", len(datasets))
    print("Destination Gold :", GOLD_PATH)
    print("[SUCCESS] Pipeline Silver to Gold terminé")

finally:
    spark.stop()
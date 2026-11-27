# Pipeline principal de la couche Gold en fonction de la couche bronze le temps que silver soit fini

import argparse
from datetime import datetime
from spark_session import create_spark_session, BUCKET, BRONZE_PATH, SILVER_PATH, GOLD_PATH
from gold.demand_by_hour import demand_by_hour
from gold.demand_by_season import demand_by_season, demand_by_month

parser = argparse.ArgumentParser()
parser.add_argument("--preview-bronze", action="store_true", help="Tester les analyses sur Bronze")
args = parser.parse_args()

spark = create_spark_session("Bike-Sharing-Gold")

try:
    print("\n=== PIPELINE GOLD ===")
    print("Namespace :", BUCKET)
    print("Date et heure :", datetime.now().astimezone().isoformat())
    print("Version Spark :", spark.version)

    if args.preview_bronze:
        print("Mode : TEST BRONZE")
        df_hour = spark.read.csv(f"{BRONZE_PATH}/hour.csv", header=True, inferSchema=True)
    else:
        print("Mode : PRODUCTION GOLD")
        df_hour = spark.read.parquet(f"{SILVER_PATH}/hour")

    df_hour.createOrReplaceTempView("bike_hour")
    print("Nombre d'observations :", df_hour.count())

    datasets = {
        "demand_by_hour": demand_by_hour(spark),
        "demand_by_season": demand_by_season(spark),
        "demand_by_month": demand_by_month(spark)
    }

    for name, df in datasets.items():
        print(f"\n=== {name} ===")
        df.show(50, truncate=False)

        if not args.preview_bronze:
            output_path = f"{GOLD_PATH}/{name}"
            df.write.mode("overwrite").parquet(output_path)
            print("Dataset enregistré :", output_path)

    if args.preview_bronze:
        print("\nTest terminé : aucune écriture dans Gold.")
    else:
        print("\nPipeline Gold terminé.")

finally:
    spark.stop()
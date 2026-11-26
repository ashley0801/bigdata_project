from datetime import datetime
from pyspark.sql import functions as F
from spark_session import create_spark_session, BUCKET, BRONZE_PATH

spark = create_spark_session("Bike-Sharing-Profiling")

df_hour = spark.read.csv(
    f"{BRONZE_PATH}/hour.csv",
    header=True,
    inferSchema=True
)

df_day = spark.read.csv(
    f"{BRONZE_PATH}/day.csv",
    header=True,
    inferSchema=True
)

datasets = {
    "hour.csv": df_hour,
    "day.csv": df_day
}

print("=== DATA PROFILING ===")
print("Namespace :", BUCKET)
print("Date et heure :", datetime.now().astimezone().isoformat())

numeric_columns = [
    "temp", "atemp", "hum", "windspeed",
    "casual", "registered", "cnt"
]

categorical_columns = [
    "season", "yr", "mnth", "holiday",
    "weekday", "workingday", "weathersit"
]

for name, df in datasets.items():

    print(f"\n{'=' * 60}")
    print(f"DATASET : {name}")
    print(f"{'=' * 60}")

    # 1. Dimensions
    print("\n--- Dimensions ---")
    print("Nombre de lignes :", df.count())
    print("Nombre de colonnes :", len(df.columns))

    # 2. Schéma
    print("\n--- Schéma ---")
    df.printSchema()

    # 3. Aperçu des données
    print("\n--- Aperçu ---")
    df.show(5, truncate=False)

    # 4. Statistiques descriptives
    print("\n--- Statistiques descriptives ---")
    df.select(numeric_columns).summary(
        "count", "mean", "stddev",
        "min", "25%", "50%", "75%", "max"
    ).show()

    # 5. Période couverte
    print("\n--- Période couverte ---")
    df.select(
        F.min("dteday").alias("first_date"),
        F.max("dteday").alias("last_date"),
        F.countDistinct("dteday").alias("distinct_days")
    ).show()

    # 6. Variables catégorielles
    print("\n--- Distributions catégorielles ---")

    for column in categorical_columns:
        print(f"\nDistribution de {column}")

        df.groupBy(column) \
            .count() \
            .orderBy(column) \
            .show()

# 7. Comparaison des schémas
print("\n=== COMPARAISON DES DEUX DATASETS ===")

hour_columns = set(df_hour.columns)
day_columns = set(df_day.columns)

print("Colonnes communes :", sorted(hour_columns & day_columns))
print("Colonnes propres à hour :", hour_columns - day_columns)
print("Colonnes propres à day :", day_columns - hour_columns)

spark.stop()
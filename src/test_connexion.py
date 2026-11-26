# Utilise Spark pour lire les données S3
from datetime import datetime
from spark_session import create_spark_session, BUCKET, BRONZE_PATH

spark = create_spark_session("Bike-Sharing-Connexion-S3")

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

print("\n=== VALIDATION DE LA CONNEXION SPARK - S3 ===")

print("Namespace :", BUCKET)
print("Date et heure :", datetime.now().astimezone().isoformat())
print("Version Spark :", spark.version)
print("Source S3 :", BRONZE_PATH)

print("Observations horaires :", df_hour.count())
print("Observations journalières :", df_day.count())

assert df_hour.count() == 17379
assert df_day.count() == 731

print("Connexion Spark - S3 : OK")

spark.stop()

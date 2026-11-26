# Configuration commune Spark et S3
import os
from pyspark.sql import SparkSession

BUCKET = os.environ["KUBERNETES_NAMESPACE"]

BRONZE_PATH = f"s3a://{BUCKET}/bigdata_project/bronze"
SILVER_PATH = f"s3a://{BUCKET}/bigdata_project/silver"
GOLD_PATH = f"s3a://{BUCKET}/bigdata_project/gold"


def create_spark_session(app_name="Bike-Sharing"):

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")

        # Configuration de l'accès S3
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            f"https://{os.environ['AWS_S3_ENDPOINT']}"
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            os.environ["AWS_ACCESS_KEY_ID"]
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            os.environ["AWS_SECRET_ACCESS_KEY"]
        )
        .config(
            "spark.hadoop.fs.s3a.session.token",
            os.environ["AWS_SESSION_TOKEN"]
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true"
        )
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem"
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint.region",
            "us-east-1"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark

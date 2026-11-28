"""
Schémas explicites des datasets Bronze Bike Sharing.
"""

from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    DoubleType,
    DateType
)


# Schéma du dataset journalier
DAY_SCHEMA = StructType([
    StructField("instant", IntegerType(), True),
    StructField("dteday", DateType(), True),
    StructField("season", IntegerType(), True),
    StructField("yr", IntegerType(), True),
    StructField("mnth", IntegerType(), True),
    StructField("holiday", IntegerType(), True),
    StructField("weekday", IntegerType(), True),
    StructField("workingday", IntegerType(), True),
    StructField("weathersit", IntegerType(), True),
    StructField("temp", DoubleType(), True),
    StructField("atemp", DoubleType(), True),
    StructField("hum", DoubleType(), True),
    StructField("windspeed", DoubleType(), True),
    StructField("casual", IntegerType(), True),
    StructField("registered", IntegerType(), True),
    StructField("cnt", IntegerType(), True)
])


# Schéma du dataset horaire
# Identique au schéma journalier avec hr après mnth
HOUR_SCHEMA = StructType(
    DAY_SCHEMA.fields[:5]
    + [StructField("hr", IntegerType(), True)]
    + DAY_SCHEMA.fields[5:]
)
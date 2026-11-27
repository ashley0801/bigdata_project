
# Analyse Gold : demande de vélos selon les conditions météo


def demand_by_weather(spark):
    return spark.sql("""
        SELECT
            weather_code,
            weather_label,
            COUNT(*) AS observations,
            SUM(total_rentals) AS total_rentals,
            SUM(casual_rentals) AS total_casual,
            SUM(registered_rentals) AS total_registered,
            ROUND(AVG(total_rentals), 2) AS avg_rentals,
            ROUND(AVG(casual_rentals), 2) AS avg_casual,
            ROUND(AVG(registered_rentals), 2) AS avg_registered
        FROM bike_hour
        WHERE NOT is_imputed
            AND weather_code IS NOT NULL
            AND weather_label IS NOT NULL
        GROUP BY weather_code, weather_label
        ORDER BY weather_code
    """)

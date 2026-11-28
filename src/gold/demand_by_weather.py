# Analyse Gold : demande de vélos selon les conditions météo journalières

def demand_by_weather(spark):
    return spark.sql("""
        WITH weather_stats AS (
            SELECT weather_code, weather_label, COUNT(*) AS observations,
                SUM(total_rentals) AS total_rentals, SUM(casual_rentals) AS total_casual,
                SUM(registered_rentals) AS total_registered,
                ROUND(AVG(total_rentals), 2) AS avg_daily_rentals,
                ROUND(AVG(casual_rentals), 2) AS avg_daily_casual,
                ROUND(AVG(registered_rentals), 2) AS avg_daily_registered,
                MIN(total_rentals) AS min_daily_rentals, MAX(total_rentals) AS max_daily_rentals,
                ROUND(STDDEV(total_rentals), 2) AS std_daily_rentals
            FROM bike_day
            WHERE weather_code IS NOT NULL AND weather_label IS NOT NULL
            GROUP BY weather_code, weather_label
        )
        SELECT *, DENSE_RANK() OVER (ORDER BY avg_daily_rentals DESC) AS demand_rank
        FROM weather_stats
        ORDER BY weather_code
    """)
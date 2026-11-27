
# Analyse Gold : demande selon les conditions météorologiques (vent, humidite,temperature)

def weather_analysis(spark):
    return spark.sql("""
        WITH weather_data AS (
            SELECT 'temperature' AS weather_factor, FLOOR(temp * 10) / 10.0 AS range_start, cnt
            FROM bike_hour
            UNION ALL
            SELECT 'humidity' AS weather_factor, FLOOR(hum * 10) / 10.0 AS range_start, cnt
            FROM bike_hour
            UNION ALL
            SELECT 'wind_speed' AS weather_factor, FLOOR(windspeed * 10) / 10.0 AS range_start, cnt
            FROM bike_hour
        ),
        weather_stats AS (
            SELECT weather_factor, range_start, ROUND(range_start + 0.1, 2) AS range_end,
                COUNT(*) AS observations, SUM(cnt) AS total_rentals,
                ROUND(AVG(cnt), 2) AS avg_rentals, MIN(cnt) AS min_rentals,
                MAX(cnt) AS max_rentals, ROUND(STDDEV(cnt), 2) AS std_rentals
            FROM weather_data
            GROUP BY weather_factor, range_start
        )
        SELECT *, 
        DENSE_RANK() OVER (PARTITION BY weather_factor ORDER BY avg_rentals DESC) AS demand_rank
        FROM weather_stats
        ORDER BY weather_factor, range_start
    """)
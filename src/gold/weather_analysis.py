# Analyse Gold : demande selon les conditions météorologiques 

def weather_analysis(spark):
    return spark.sql("""
        WITH weather_data AS (
            SELECT 'temperature' AS weather_factor, 'Celsius' AS unit,
                CAST(SPLIT(temperature_band, '-')[0] AS INT) AS range_start,
                CAST(SPLIT(temperature_band, '-')[1] AS INT) AS range_end, total_rentals
            FROM bike_hour
            WHERE temperature_celsius IS NOT NULL AND temperature_band IS NOT NULL

            UNION ALL

            SELECT 'humidity' AS weather_factor, 'Percent' AS unit,
                LEAST(FLOOR(humidity_pct / 20) * 20, 80) AS range_start,
                LEAST(FLOOR(humidity_pct / 20) * 20 + 20, 100) AS range_end, total_rentals
            FROM bike_hour
            WHERE humidity_pct IS NOT NULL

            UNION ALL

            SELECT 'wind_speed' AS weather_factor, 'Source unit' AS unit,
                FLOOR(wind_speed / 10) * 10 AS range_start,
                FLOOR(wind_speed / 10) * 10 + 10 AS range_end, total_rentals
            FROM bike_hour
            WHERE wind_speed IS NOT NULL
        ),
        weather_stats AS (
            SELECT weather_factor, unit, range_start, range_end,
                COUNT(*) AS observations, SUM(total_rentals) AS total_rentals,
                ROUND(AVG(total_rentals), 2) AS avg_rentals, MIN(total_rentals) AS min_rentals,
                MAX(total_rentals) AS max_rentals, ROUND(STDDEV(total_rentals), 2) AS std_rentals
            FROM weather_data
            GROUP BY weather_factor, unit, range_start, range_end
        )
        SELECT *,
            DENSE_RANK() OVER (PARTITION BY weather_factor ORDER BY avg_rentals DESC) AS demand_rank
        FROM weather_stats
        ORDER BY weather_factor, range_start
    """)
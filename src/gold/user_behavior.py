# Analyse Gold : demande selon le comportement des utilisateurs 

def user_behavior(spark):
    return spark.sql("""
        WITH behavior_stats AS (
            SELECT hour, weekday_code, weekday_name, is_working_day, is_holiday, day_type,
                COUNT(*) AS observations, SUM(total_rentals) AS total_rentals,
                ROUND(AVG(total_rentals), 2) AS avg_rentals, MIN(total_rentals) AS min_rentals,
                MAX(total_rentals) AS max_rentals, ROUND(STDDEV(total_rentals), 2) AS std_rentals
            FROM bike_hour
            GROUP BY hour, weekday_code, weekday_name, is_working_day, is_holiday, day_type
        )
        SELECT *,
            DENSE_RANK() OVER (PARTITION BY weekday_code, is_working_day, is_holiday 
            ORDER BY avg_rentals DESC) AS demand_rank
        FROM behavior_stats
        ORDER BY weekday_code, is_working_day, is_holiday, hour
    """)
# Analyse Gold : demande selon le comportement des utilisateurs selon bronze

def user_behavior(spark):
    return spark.sql("""
        WITH behavior_stats AS (
            SELECT hr AS hour, weekday, workingday, holiday,
                COUNT(*) AS observations, SUM(cnt) AS total_rentals,
                ROUND(AVG(cnt), 2) AS avg_rentals, MIN(cnt) AS min_rentals,
                MAX(cnt) AS max_rentals, ROUND(STDDEV(cnt), 2) AS std_rentals
            FROM bike_hour
            GROUP BY hr, weekday, workingday, holiday
        )
        SELECT *, 
        DENSE_RANK() OVER (PARTITION BY weekday, workingday, holiday ORDER BY avg_rentals DESC) 
        AS demand_rank
        FROM behavior_stats
        ORDER BY weekday, workingday, holiday, hour
    """)

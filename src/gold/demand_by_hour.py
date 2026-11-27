
# Analyse Gold : demande de vélos par heure en fonction de bronze le temps que silver soit fini

def demand_by_hour(spark):
    return spark.sql("""
        WITH hourly_stats AS (
            SELECT hr AS hour, COUNT(*) AS observations, SUM(cnt) AS total_rentals,
                ROUND(AVG(cnt), 2) AS avg_rentals, MIN(cnt) AS min_rentals,
                MAX(cnt) AS max_rentals, ROUND(STDDEV(cnt), 2) AS std_rentals
            FROM bike_hour
            GROUP BY hr
        )
        SELECT *, DENSE_RANK() OVER (ORDER BY avg_rentals DESC) AS demand_rank
        FROM hourly_stats
        ORDER BY hour
    """)

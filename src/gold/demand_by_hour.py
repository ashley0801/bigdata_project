# Analyse Gold : demande de vélos par heure 

def demand_by_hour(spark):
    return spark.sql("""
        WITH hourly_stats AS (
            SELECT hour, COUNT(*) AS observations, SUM(total_rentals) AS total_rentals,
                ROUND(AVG(total_rentals), 2) AS avg_rentals, MIN(total_rentals) AS min_rentals,
                MAX(total_rentals) AS max_rentals, ROUND(STDDEV(total_rentals), 2) AS std_rentals
            FROM bike_hour
            GROUP BY hour
        )
        SELECT *, DENSE_RANK() OVER (ORDER BY avg_rentals DESC) AS demand_rank
        FROM hourly_stats
        ORDER BY hour
    """)
# Analyse Gold : demande de vélos par saison et par mois en fonction de gold

def demand_by_season(spark):
    return spark.sql("""
        WITH seasonal_stats AS (
            SELECT season, COUNT(*) AS observations, SUM(cnt) AS total_rentals,
                ROUND(AVG(cnt), 2) AS avg_rentals, MIN(cnt) AS min_rentals,
                MAX(cnt) AS max_rentals, ROUND(STDDEV(cnt), 2) AS std_rentals
            FROM bike_hour
            GROUP BY season
        )
        SELECT *, DENSE_RANK() OVER (ORDER BY avg_rentals DESC) AS demand_rank
        FROM seasonal_stats
        ORDER BY season
    """)


def demand_by_month(spark):
    return spark.sql("""
        WITH monthly_stats AS (
            SELECT mnth AS month, COUNT(*) AS observations, SUM(cnt) AS total_rentals,
                ROUND(AVG(cnt), 2) AS avg_rentals, MIN(cnt) AS min_rentals,
                MAX(cnt) AS max_rentals, ROUND(STDDEV(cnt), 2) AS std_rentals
            FROM bike_hour
            GROUP BY mnth
        )
        SELECT *, DENSE_RANK() OVER (ORDER BY avg_rentals DESC) AS demand_rank
        FROM monthly_stats
        ORDER BY month
    """)
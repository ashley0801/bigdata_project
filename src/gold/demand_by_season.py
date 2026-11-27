# Analyse Gold : demande de vélos par saison et par mois 

def demand_by_season(spark):
    return spark.sql("""
        WITH seasonal_stats AS (
            SELECT season_code, season_name, COUNT(*) AS observations, SUM(total_rentals) 
            AS total_rentals,
                ROUND(AVG(total_rentals), 2) AS avg_rentals, MIN(total_rentals) AS min_rentals,
                MAX(total_rentals) AS max_rentals, ROUND(STDDEV(total_rentals), 2) AS std_rentals
            FROM bike_hour
            GROUP BY season_code, season_name
        )
        SELECT *, DENSE_RANK() OVER (ORDER BY avg_rentals DESC) AS demand_rank
        FROM seasonal_stats
        ORDER BY season_code
    """)


def demand_by_month(spark):
    return spark.sql("""
        WITH monthly_stats AS (
            SELECT month, month_name, COUNT(*) AS observations, SUM(total_rentals) AS total_rentals,
                ROUND(AVG(total_rentals), 2) AS avg_rentals, MIN(total_rentals) AS min_rentals,
                MAX(total_rentals) AS max_rentals, ROUND(STDDEV(total_rentals), 2) AS std_rentals
            FROM bike_hour
            GROUP BY month, month_name
        )
        SELECT *, DENSE_RANK() OVER (ORDER BY avg_rentals DESC) AS demand_rank
        FROM monthly_stats
        ORDER BY month
    """)
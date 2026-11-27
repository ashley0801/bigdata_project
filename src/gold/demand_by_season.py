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
            SELECT
                year,
                month,
                month_name,
                COUNT(*) AS observations,
                SUM(total_rentals) AS total_rentals,
                SUM(casual_rentals) AS total_casual,
                SUM(registered_rentals) AS total_registered,
                ROUND(AVG(total_rentals), 2) AS avg_rentals,
                MIN(total_rentals) AS min_rentals,
                MAX(total_rentals) AS max_rentals,
                ROUND(STDDEV(total_rentals), 2) AS std_rentals
            FROM bike_hour
            GROUP BY year, month, month_name
        ),
        monthly_comparison AS (
            SELECT *,
                LAG(total_rentals) OVER (
                    ORDER BY year, month
                ) AS previous_month_rentals,
                LAG(total_rentals) OVER (
                    PARTITION BY month
                    ORDER BY year
                ) AS previous_year_rentals
            FROM monthly_stats
        )
        SELECT *,
            ROUND(
                100.0 * (total_rentals - previous_month_rentals)
                / NULLIF(previous_month_rentals, 0),
                2
            ) AS monthly_growth_pct,
            ROUND(
                100.0 * (total_rentals - previous_year_rentals)
                / NULLIF(previous_year_rentals, 0),
                2
            ) AS yearly_growth_pct,
            DENSE_RANK() OVER (
                ORDER BY avg_rentals DESC
            ) AS demand_rank
        FROM monthly_comparison
        ORDER BY year, month
    """)
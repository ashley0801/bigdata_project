# Analyse Gold : demande selon les utilisateurs abonnés et non-abonnés

def user_type_analysis(spark):
    return spark.sql("""
        WITH user_stats AS (
            SELECT hour, season_code, season_name, is_working_day, day_type, COUNT(*) 
            AS observations,
                SUM(registered_rentals) AS total_registered, SUM(casual_rentals) AS total_casual,
                SUM(total_rentals) AS total_rentals, ROUND(AVG(registered_rentals), 2) 
                AS avg_registered,
                ROUND(AVG(casual_rentals), 2) AS avg_casual, ROUND(AVG(total_rentals), 2) 
                AS avg_rentals
            FROM bike_hour
            GROUP BY hour, season_code, season_name, is_working_day, day_type
        )
        SELECT *,
            ROUND(100.0 * total_registered / NULLIF(total_rentals, 0), 2) AS registered_percentage,
            ROUND(100.0 * total_casual / NULLIF(total_rentals, 0), 2) AS casual_percentage
        FROM user_stats
        ORDER BY season_code, is_working_day, hour
    """)
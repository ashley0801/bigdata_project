# Analyse Gold : demande selon les utilisateurs abonnés et non-abonnés

def user_type_analysis(spark):
    return spark.sql("""
        WITH user_stats AS (
            SELECT hr AS hour, season, workingday, COUNT(*) AS observations,
                SUM(registered) AS total_registered, SUM(casual) AS total_casual,
                SUM(cnt) AS total_rentals, ROUND(AVG(registered), 2) AS avg_registered,
                ROUND(AVG(casual), 2) AS avg_casual, ROUND(AVG(cnt), 2) AS avg_rentals
            FROM bike_hour
            GROUP BY hr, season, workingday
        )
        SELECT *,
            ROUND(100.0 * total_registered / NULLIF(total_rentals, 0), 2) AS registered_percentage,
            ROUND(100.0 * total_casual / NULLIF(total_rentals, 0), 2) AS casual_percentage
        FROM user_stats
        ORDER BY season, workingday, hour
    """)
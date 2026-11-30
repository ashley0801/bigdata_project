"""Independent verification of Spark Gold results using DuckDB."""

import os
import subprocess
import tempfile
from datetime import datetime, timezone

import duckdb


BUCKET = os.environ["KUBERNETES_NAMESPACE"]
BASE_PATH = f"s3://{BUCKET}/bigdata_project"


def main():
    print("===== INDEPENDENT VERIFICATION: DUCKDB =====")
    print(f"Namespace : {BUCKET}")
    print(f"Date : {datetime.now(timezone.utc).isoformat()}")

    with tempfile.TemporaryDirectory() as tmp:
        # Download Bronze and Gold datasets from S3
        paths = [
            ("bronze/day.csv", "day.csv"),
            ("bronze/hour.csv", "hour.csv"),
            ("gold/demand_by_hour/", "gold_hour/"),
            ("gold/demand_by_month/", "gold_month/"),
        ]

        for source, target in paths:
            command = [
                "aws", "s3", "cp",
                f"{BASE_PATH}/{source}",
                f"{tmp}/{target}",
                "--only-show-errors",
            ]

            if source.endswith("/"):
                command.append("--recursive")

            subprocess.run(command, check=True)

        con = duckdb.connect()
        con.execute("SET threads = 2")
        con.execute("SET memory_limit = '256MB'")

        # Independent calculation from raw CSV files
        bronze_totals = con.execute(f"""
            SELECT SUM(cnt), SUM(casual), SUM(registered)
            FROM read_csv_auto('{tmp}/day.csv')
        """).fetchone()

        # Spark results stored in Gold Parquet
        gold_totals = con.execute(f"""
            SELECT SUM(total_rentals),
                   SUM(total_casual),
                   SUM(total_registered)
            FROM read_parquet('{tmp}/gold_month/*.parquet')
        """).fetchone()

        print("\n--- 1. Global totals ---")

        metrics = ["Total rentals", "Casual", "Registered"]

        for metric, bronze, gold in zip(
            metrics, bronze_totals, gold_totals
        ):
            print(
                f"{metric}: Bronze={bronze}, "
                f"Gold={gold}, Difference={bronze - gold}"
            )

        assert bronze_totals == gold_totals, "Totals mismatch"

        # Independent hourly aggregation
        bronze_hour = con.execute(f"""
            SELECT hr, SUM(cnt)
            FROM read_csv_auto('{tmp}/hour.csv')
            GROUP BY hr
            ORDER BY hr
        """).fetchall()

        gold_hour = con.execute(f"""
            SELECT hour, total_rentals
            FROM read_parquet('{tmp}/gold_hour/*.parquet')
            ORDER BY hour
        """).fetchall()

        print("\n--- 2. Hourly demand ---")
        print(f"Bronze groups: {len(bronze_hour)}")
        print(f"Gold groups: {len(gold_hour)}")

        assert len(bronze_hour) == 24
        assert bronze_hour == gold_hour, "Hourly mismatch"

        print("[PASS] All 24 hourly totals match")

        # Independent monthly aggregation
        bronze_month = con.execute(f"""
            SELECT 2011 + yr, mnth,
                   SUM(cnt), SUM(casual), SUM(registered)
            FROM read_csv_auto('{tmp}/day.csv')
            GROUP BY yr, mnth
            ORDER BY yr, mnth
        """).fetchall()

        gold_month = con.execute(f"""
            SELECT year, month, total_rentals,
                   total_casual, total_registered
            FROM read_parquet('{tmp}/gold_month/*.parquet')
            ORDER BY year, month
        """).fetchall()

        print("\n--- 3. Monthly demand ---")
        print(f"Bronze groups: {len(bronze_month)}")
        print(f"Gold groups: {len(gold_month)}")

        assert len(bronze_month) == 24
        assert bronze_month == gold_month, "Monthly mismatch"

        print("[PASS] All 24 monthly groups match")

        con.close()

        print("\n============================================")
        print("[SUCCESS] Independent verification passed")
        print("Spark and DuckDB results are identical")
        print("============================================")


if __name__ == "__main__":
    main()
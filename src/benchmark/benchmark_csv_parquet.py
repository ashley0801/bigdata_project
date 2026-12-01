"""Benchmark CSV vs Parquet using DuckDB."""

import os
import statistics
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb


BUCKET = os.environ["KUBERNETES_NAMESPACE"]
SOURCE = f"s3://{BUCKET}/bigdata_project/bronze/hour.csv"
REPETITIONS = 10


def measure(query):
    durations = []

    for _ in range(REPETITIONS):
        con = duckdb.connect()
        con.execute("SET threads = 2")
        con.execute("SET memory_limit = '256MB'")

        start = time.perf_counter()
        con.execute(query).fetchall()
        durations.append(time.perf_counter() - start)

        con.close()

    return statistics.median(durations) * 1000


def main():
    print("===== BENCHMARK CSV VS PARQUET =====")
    print(f"Namespace: {BUCKET}")
    print(f"Date: {datetime.now(timezone.utc).isoformat()}")
    print(f"DuckDB version: {duckdb.__version__}")
    print(f"Repetitions: {REPETITIONS}")
    print("Metric: median execution time")

    with tempfile.TemporaryDirectory() as tmp:
        csv_path = Path(tmp) / "hour.csv"
        parquet_path = Path(tmp) / "hour.parquet"

        subprocess.run(
            [
                "aws", "s3", "cp",
                SOURCE, str(csv_path),
                "--only-show-errors"
            ],
            check=True
        )

        csv_source = f"read_csv_auto('{csv_path}')"
        parquet_source = f"read_parquet('{parquet_path}')"

        con = duckdb.connect()
        con.execute("SET threads = 2")
        con.execute("SET memory_limit = '256MB'")

        # Convert the same raw data without transformation
        con.execute(f"""
            COPY (
                SELECT * FROM {csv_source}
            )
            TO '{parquet_path}'
            (FORMAT PARQUET, COMPRESSION SNAPPY)
        """)

        # Verify that both formats contain identical data
        csv_data = con.execute(f"""
            SELECT * FROM {csv_source}
            ORDER BY instant
        """).fetchall()

        parquet_data = con.execute(f"""
            SELECT * FROM {parquet_source}
            ORDER BY instant
        """).fetchall()

        assert csv_data == parquet_data

        print("\n--- DATA VALIDATION ---")
        print(f"CSV rows: {len(csv_data)}")
        print(f"Parquet rows: {len(parquet_data)}")
        print("[PASS] Identical data")

        con.close()

        # Storage comparison
        csv_size = csv_path.stat().st_size
        parquet_size = parquet_path.stat().st_size

        reduction = 100 * (1 - parquet_size / csv_size)

        print("\n--- STORAGE SIZE ---")
        print(f"CSV: {csv_size / 1024:.2f} KiB")
        print(f"Parquet: {parquet_size / 1024:.2f} KiB")
        print(f"Size reduction: {reduction:.2f}%")

        # Full read comparison
        csv_read = measure(f"SELECT * FROM {csv_source}")
        parquet_read = measure(
            f"SELECT * FROM {parquet_source}"
        )

        print("\n--- FULL READ ---")
        print(f"CSV: {csv_read:.3f} ms")
        print(f"Parquet: {parquet_read:.3f} ms")
        print(f"Speedup: {csv_read / parquet_read:.2f}x")

        # Analytical query comparison
        aggregation = """
            SELECT hr, SUM(cnt)
            FROM {source}
            GROUP BY hr
            ORDER BY hr
        """

        csv_agg = measure(
            aggregation.format(source=csv_source)
        )

        parquet_agg = measure(
            aggregation.format(source=parquet_source)
        )

        print("\n--- AGGREGATION BY HOUR ---")
        print(f"CSV: {csv_agg:.3f} ms")
        print(f"Parquet: {parquet_agg:.3f} ms")
        print(f"Speedup: {csv_agg / parquet_agg:.2f}x")

        print("\n===================================")
        print("[SUCCESS] Benchmark completed")
        print("===================================")


if __name__ == "__main__":
    main()
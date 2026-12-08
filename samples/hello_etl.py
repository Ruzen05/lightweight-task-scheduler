"""Sample safe Python ETL job for Mini Airflow demos and tests."""

from __future__ import annotations

import argparse
from datetime import UTC, datetime


def main() -> int:
    parser = argparse.ArgumentParser(description="Run a sample ETL pipeline step.")
    parser.add_argument("--source", default="orders_db", help="Input source name")
    parser.add_argument("--rows", type=int, default=250, help="Number of rows to process")
    args = parser.parse_args()

    ts = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{ts}] [EXTRACT] Connected to source={args.source}")
    print(f"[{ts}] [TRANSFORM] Normalized {args.rows} records")
    print(f"[{ts}] [LOAD] Committed {args.rows} records to warehouse successfully")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

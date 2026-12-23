"""Run the same pipeline without Airflow: python -m bcb_pipeline --start 2024-01-01"""

from __future__ import annotations

import argparse
from datetime import date, timedelta

from . import client, warehouse


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--start", type=date.fromisoformat, default=date.today() - timedelta(days=730)
    )
    parser.add_argument("--end", type=date.fromisoformat, default=date.today())
    parser.add_argument("--db", default="data/bcb.duckdb")
    args = parser.parse_args()

    con = warehouse.connect(args.db)
    for name, code in client.SERIES.items():
        print(f"{name}: {warehouse.load(con, name, client.fetch(code, args.start, args.end))} rows")
    warehouse.check(con)
    print(f"monthly_indicators: {warehouse.build_mart(con)} months\n")
    con.sql("SELECT * FROM monthly_indicators ORDER BY month DESC LIMIT 6").show()


if __name__ == "__main__":
    main()

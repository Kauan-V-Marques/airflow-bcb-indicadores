"""Daily DAG: fetch BCB series in parallel, load them in one writer, check, model."""

from __future__ import annotations

import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task

DATA_DIR = Path(os.environ.get("BCB_DATA_DIR", "/tmp/bcb"))
DB_PATH = DATA_DIR / "bcb.duckdb"


@dag(
    schedule="0 11 * * 1-5",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    params={"lookback_days": 730},
    tags=["bcb", "duckdb"],
)
def bcb_indicators():
    @task
    def list_series() -> list[dict]:
        from bcb_pipeline.client import SERIES

        return [{"name": name, "code": code} for name, code in SERIES.items()]

    @task
    def extract(series: dict, params: dict | None = None, run_id: str | None = None) -> dict:
        from bcb_pipeline import client

        end = date.today()
        start = end - timedelta(days=int(params["lookback_days"]))
        rows = client.fetch(series["code"], start, end)
        safe_run = "".join(c if c.isalnum() else "_" for c in run_id)
        path = DATA_DIR / "raw" / safe_run / f"{series['name']}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(rows))
        return {"name": series["name"], "path": str(path)}

    @task
    def load(files: list[dict]) -> None:
        from bcb_pipeline import warehouse

        with warehouse.connect(DB_PATH) as con:
            for item in files:
                warehouse.load(con, item["name"], json.loads(Path(item["path"]).read_text()))

    @task(retries=0)
    def quality() -> None:
        from bcb_pipeline import warehouse

        with warehouse.connect(DB_PATH) as con:
            warehouse.check(con)

    @task
    def model() -> int:
        from bcb_pipeline import warehouse

        with warehouse.connect(DB_PATH) as con:
            return warehouse.build_mart(con)

    files = extract.expand(series=list_series())
    load(files) >> quality() >> model()


bcb_indicators()

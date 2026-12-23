"""Run the real DAG end to end with the HTTP layer replaced."""

import sys
from pathlib import Path

import duckdb
import pytest

pytest.importorskip("airflow")

sys.path.insert(0, str(Path(__file__).parents[1] / "dags"))

VALUES = {432: "15", 433: "0.4", 1: "5.5"}


@pytest.fixture
def module(tmp_path, monkeypatch):
    import bcb_indicators

    from bcb_pipeline import client

    monkeypatch.setattr(bcb_indicators, "DATA_DIR", tmp_path)
    monkeypatch.setattr(bcb_indicators, "DB_PATH", tmp_path / "bcb.duckdb")
    monkeypatch.setattr(client, "fetch", lambda code, start, end: [(end.isoformat(), VALUES[code])])
    return bcb_indicators


def test_structure(module):
    dag = module.bcb_indicators()
    assert dag.task_ids == ["list_series", "extract", "load", "quality", "model"]
    assert dag.get_task("load").upstream_task_ids == {"extract"}
    assert dag.get_task("model").upstream_task_ids == {"quality"}


def test_full_run(module, tmp_path):
    run = module.bcb_indicators().test()
    assert run.state == "success"
    with duckdb.connect(str(tmp_path / "bcb.duckdb")) as con:
        assert con.execute("SELECT count(*) FROM observations").fetchone() == (3,)
        assert con.execute("SELECT selic_eom, usd_avg FROM monthly_indicators").fetchone() == (
            15,
            5.5,
        )

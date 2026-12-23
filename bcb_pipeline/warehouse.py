"""DuckDB storage: idempotent load, quality checks and the monthly mart."""

from __future__ import annotations

from pathlib import Path

import duckdb

SCHEMA = """
CREATE TABLE IF NOT EXISTS observations (
    series VARCHAR NOT NULL,
    ref_date DATE NOT NULL,
    value DECIMAL(18, 6) NOT NULL,
    loaded_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    PRIMARY KEY (series, ref_date)
)
"""

# Plausible limits. A value outside them is a broken payload, not a market move.
LIMITS = {"selic_target": (0, 50), "ipca": (-5, 10), "usd_brl": (0.5, 20)}

MART = """
CREATE OR REPLACE TABLE monthly_indicators AS
WITH selic AS (
    SELECT date_trunc('month', ref_date)::DATE AS month,
           arg_max(value, ref_date)::DOUBLE AS selic_eom
    FROM observations WHERE series = 'selic_target' GROUP BY 1
),
usd AS (
    SELECT date_trunc('month', ref_date)::DATE AS month, avg(value)::DOUBLE AS usd_avg
    FROM observations WHERE series = 'usd_brl' GROUP BY 1
),
ipca AS (
    SELECT date_trunc('month', ref_date)::DATE AS month, value::DOUBLE AS ipca_month,
           (exp(sum(ln(1 + value::DOUBLE / 100)) OVER last12) - 1) * 100 AS compounded,
           count(*) OVER last12 AS n,
           min(ref_date) OVER last12 AS first_date
    FROM observations WHERE series = 'ipca'
    WINDOW last12 AS (ORDER BY ref_date ROWS BETWEEN 11 PRECEDING AND CURRENT ROW)
),
inflation AS (
    -- Only publish the 12-month figure when the 12 months are there and consecutive.
    SELECT month, ipca_month,
           CASE WHEN n = 12 AND date_diff('month', first_date, month) = 11
                THEN compounded END AS ipca_12m
    FROM ipca
)
SELECT month, selic_eom, ipca_month, ipca_12m, usd_avg,
       ((1 + selic_eom / 100) / (1 + ipca_12m / 100) - 1) * 100 AS real_rate_12m
FROM selic FULL JOIN inflation USING (month) FULL JOIN usd USING (month)
ORDER BY month
"""


class QualityError(ValueError):
    """Raised when loaded data violates a quality rule."""


def connect(path: str | Path) -> duckdb.DuckDBPyConnection:
    if str(path) != ":memory:":
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute(SCHEMA)
    return con


def load(con, series: str, rows: list[tuple[str, str]]) -> int:
    """Upsert rows, so a retry or a backfill never duplicates an observation."""
    if rows:
        con.executemany(
            """INSERT INTO observations (series, ref_date, value) VALUES (?, ?, ?)
               ON CONFLICT (series, ref_date) DO UPDATE
               SET value = excluded.value, loaded_at = excluded.loaded_at""",
            [(series, day, value) for day, value in rows],
        )
    return len(rows)


def check(con) -> None:
    problems = []
    for series, (low, high) in LIMITS.items():
        total, bad = con.execute(
            """SELECT count(*), count(*) FILTER (value NOT BETWEEN ? AND ?)
               FROM observations WHERE series = ?""",
            [low, high, series],
        ).fetchone()
        if total == 0:
            problems.append(f"{series}: no observations")
        if bad:
            problems.append(f"{series}: {bad} value(s) outside [{low}, {high}]")
    if problems:
        raise QualityError("; ".join(problems))


def build_mart(con) -> int:
    con.execute(MART)
    return con.execute("SELECT count(*) FROM monthly_indicators").fetchone()[0]

"""Client for the public BCB SGS API (no key required)."""

from __future__ import annotations

import time
from datetime import date, datetime, timedelta
from decimal import Decimal

import requests

URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{code}/dados"

# name -> SGS series code
SERIES = {
    "selic_target": 432,  # % per year, daily
    "ipca": 433,  # % per month, monthly
    "usd_brl": 1,  # BRL per USD (sell), business days
}

# The API rejects daily-series requests that span more than ten years.
MAX_WINDOW_DAYS = 3650


def windows(start: date, end: date, size: int = MAX_WINDOW_DAYS) -> list[tuple[date, date]]:
    """Split [start, end] into consecutive, non-overlapping windows."""
    if start > end:
        raise ValueError(f"start {start} is after end {end}")
    result = []
    while start <= end:
        stop = min(start + timedelta(days=size - 1), end)
        result.append((start, stop))
        start = stop + timedelta(days=1)
    return result


def parse(payload: list[dict]) -> list[tuple[str, str]]:
    """Turn the API's dd/mm/yyyy rows into (ISO date, decimal string) pairs."""
    return [
        (
            datetime.strptime(row["data"], "%d/%m/%Y").date().isoformat(),
            str(Decimal(row["valor"])),
        )
        for row in payload
    ]


def _get(session, code: int, start: date, end: date, retries: int, wait: float) -> list[dict]:
    params = {
        "formato": "json",
        "dataInicial": start.strftime("%d/%m/%Y"),
        "dataFinal": end.strftime("%d/%m/%Y"),
    }
    for attempt in range(retries + 1):
        try:
            response = session.get(URL.format(code=code), params=params, timeout=30)
            # SGS answers 404 when the window simply has no observations yet.
            if response.status_code == 404:
                return []
            if response.status_code < 500 and response.status_code != 429:
                response.raise_for_status()
                return response.json()
            error: Exception = requests.HTTPError(f"HTTP {response.status_code}")
        # A 200 with a body that is not JSON (an HTML error page) is worth another try.
        except (requests.ConnectionError, requests.Timeout, requests.JSONDecodeError) as exc:
            error = exc
        if attempt < retries:
            time.sleep(wait * 2**attempt)
    raise RuntimeError(f"SGS series {code} failed after {retries + 1} attempts") from error


def fetch(
    code: int, start: date, end: date, session=None, retries: int = 3, wait: float = 1.0
) -> list[tuple[str, str]]:
    session = session or requests.Session()
    rows: list[tuple[str, str]] = []
    for window_start, window_end in windows(start, end):
        rows += parse(_get(session, code, window_start, window_end, retries, wait))
    # The API can return observations outside the requested window, so filter here.
    return [r for r in rows if start.isoformat() <= r[0] <= end.isoformat()]

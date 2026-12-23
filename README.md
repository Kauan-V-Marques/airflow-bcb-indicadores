# Central Bank indicators with Airflow

[![CI](https://github.com/Kauan-V-Marques/airflow-bcb-indicadores/actions/workflows/ci.yml/badge.svg)](https://github.com/Kauan-V-Marques/airflow-bcb-indicadores/actions/workflows/ci.yml)

An Airflow 3 pipeline that turns public series from the Brazilian Central Bank (BCB) into a
monthly table with the Selic target rate, IPCA inflation, the dollar and the real interest rate.

```mermaid
flowchart LR
    A[list_series] --> B1[extract Selic] & B2[extract IPCA] & B3[extract USD]
    B1 & B2 & B3 --> C[load] --> D[quality] --> E[model] --> F[(monthly_indicators)]
```

## Run it

Without Airflow, against the real API (no key needed):

```bash
pip install -e .
python -m bcb_pipeline --start 2024-01-01
```

With Airflow (Linux, macOS or WSL):

```bash
pip install -e ".[airflow,dev]"
export AIRFLOW_HOME="$PWD/.airflow" AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=false BCB_DATA_DIR="$PWD/data"
airflow standalone          # then enable bcb_indicators at http://localhost:8080
```

To reload a longer history, trigger the DAG with a larger `lookback_days`.

## The output

`monthly_indicators` has one row per month:

| Column | Meaning |
|---|---|
| `selic_eom` | Selic target on the last available day of the month, % per year |
| `ipca_month` | IPCA inflation in the month, % |
| `ipca_12m` | IPCA compounded over the last 12 months, % |
| `usd_avg` | Average BRL per USD in the month |
| `real_rate_12m` | Selic discounted by the past 12-month inflation (Fisher equation), % |

## Design decisions

- **Parallel extract, single writer.** Dynamic task mapping creates one extract task per series.
  Each writes a JSON file, and one task loads them, because DuckDB accepts one writer process at a time.
- **Safe to retry.** The load is an upsert keyed on series and date, so retries never duplicate rows,
  and values revised by the BCB replace the old ones.
- **No misleading inflation figure.** `ipca_12m` stays null unless 12 consecutive months are loaded.
- **Quality gate before the model.** An empty series or an implausible value fails the run and leaves
  the last good table in place.
- **Business logic outside the DAG.** `bcb_pipeline` does not import Airflow, so it is tested alone
  and also runs from the command line.

## Tests

`pytest` covers retries, API quirks (404 for empty periods, ten-year limit on daily series),
the mart's arithmetic and a full run of the real DAG with the HTTP layer replaced.

Limitation: extracted files live on local disk, so with several workers `BCB_DATA_DIR`
must be a shared volume or be replaced by object storage.

Data: [BCB SGS](https://www3.bcb.gov.br/sgspub/). License: MIT.

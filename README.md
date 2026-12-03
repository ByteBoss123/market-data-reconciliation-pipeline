# Market Data Ingestion and Reconciliation Pipeline

An Airflow pipeline that ingests daily OHLCV price data from two independent, real, publicly hosted
feeds, maps both onto one canonical schema, validates data correctness, reconciles the two feeds
against each other, flags abnormal price moves, and loads the result into a DuckDB warehouse.

**Headline:** reconciling the two feeds on AAPL's 506 shared trading days flagged every row with a
~300% close-price gap. The pipeline traced all of it to one cause: Feed A retroactively applies
AAPL's 2020-08-31 4-for-1 stock split, while Feed B is a 2017 snapshot that never was. After
adjusting for the split, the maximum difference falls to **0.002%** and **0 rows** remain flagged.

## Data (real, public, no API keys)

| Feed | Source | Coverage | Schema |
|---|---|---|---|
| A (primary) | [`Pubmarks/datasets`](https://github.com/Pubmarks/datasets) | AAPL 1980-2024; MSFT, NVDA, TSLA, META, GOOG, NFLX 2020-2024 | `date, open, high, low, close, volume` |
| B (secondary) | [`plotly/datasets`](https://github.com/plotly/datasets) `finance-charts-apple.csv` | AAPL, 2015-02-17 to 2017-02-17 | `AAPL.Open, AAPL.Close, ...` plus indicator columns to drop |

Live market-data APIs were not reachable from the build environment, so two independently
maintained public datasets stand in for vendor feeds. Feed B's different schema is a realistic
"new vendor sample file" that has to be mapped before it can be reconciled.

## Pipeline (Airflow DAG `market_data_pipeline`)

```
ingest_vendor_a -> normalize_vendor_a --+--> validate_data -----+
ingest_vendor_b -> normalize_vendor_b --+--> reconcile_vendors -+--> load_warehouse
                                        +--> detect_anomalies --+
```

`airflow dags test market_data_pipeline 2024-01-01` runs every task to `state=success`
(verified on Airflow 3.1.3, Python 3.13).

## Results (from `results/`)

**Validation:** 19,159 rows across both feeds checked for null required fields, OHLC consistency
(`low <= open, close <= high`), negative volume and duplicate `(ticker, date, source)` rows:
0 failures.

**Reconciliation:** 506 matched AAPL dates. The Feed B / Feed A close ratio is 4.000001 with a
standard deviation of 0.00005, so the gap is one systematic cause, not scattered defects. The
pipeline matches that ratio to AAPL's known 4-for-1 split, then proves it: dividing Feed B by 4
drops the maximum gap from 300% to 0.002% (mean 0.0008%), with 0 rows still beyond the 1%
tolerance.

**Anomaly detection:** a z-score rule (threshold 3.5) on daily log returns flags 131 days across
7 tickers. The largest line up with real events: AAPL's -73% day after its September 2000 earnings
warning, Black Monday (1987-10-19 and 10-26), MSFT -16% on 2020-03-16, META -31% on 2022-02-03 and
NFLX -43% on 2022-04-20.

**Vendor onboarding:** a fuzzy-match field mapper (`rapidfuzz`) maps unseen vendor headers to the
canonical schema. A Bloomberg-style spec (`PX_LAST`, `PX_OPEN`, ...) and a generic export
(`settle`, `shares_traded`, ...) map fully. On a deliberately messy spec it auto-accepts 3 of 6
columns and sends the rest to manual review, including one wrong best guess (`VolTraded` scored
closest to `date`), instead of applying it silently.

**Warehouse:** 18,653 Feed A rows loaded into DuckDB table `market_data`, keyed on `(ticker, date)`.

## Tests

`pytest tests/ -v`: 10 passing tests for validation, reconciliation (including the split-ratio
root-cause logic), anomaly detection and the field mapper. No network needed.

## Run

```bash
pip install -r requirements.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.3/constraints-3.13.txt"

# Stages one by one
python -m src.ingest && python -m src.normalize && python -m src.validate
python -m src.reconcile && python -m src.anomaly && python -m src.load_warehouse

# Or the full DAG
export AIRFLOW_HOME=$(pwd)/airflow_home AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow db migrate
airflow dags test market_data_pipeline 2024-01-01

pytest tests/ -v
```

## Layout

```
dags/market_data_pipeline_dag.py   Airflow DAG (TaskFlow API)
src/config.py                      Canonical schema, ticker universe, source URLs, thresholds
src/ingest.py                      HTTP ingestion with retries; tolerates missing upstream files
src/normalize.py                   Maps both feeds onto the canonical schema
src/vendor_onboarding.py           Fuzzy-match field mapper and onboarding report
src/validate.py                    Null, OHLC-consistency, negative-volume and duplicate checks
src/reconcile.py                   Cross-feed reconciliation and root-cause diagnosis
src/anomaly.py                     Z-score anomaly detection on daily log returns
src/load_warehouse.py              DuckDB warehouse load
tests/test_pipeline.py             10 offline tests
results/                           Reports from the real run
```

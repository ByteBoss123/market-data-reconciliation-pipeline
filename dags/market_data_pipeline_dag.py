"""
Airflow DAG: market_data_pipeline

Ingests two independent real vendor feeds, normalizes them onto a
canonical schema, validates data quality, reconciles the overlapping
AAPL window across vendors (with automated root-cause diagnosis),
runs statistical anomaly detection, and loads the result into a
DuckDB warehouse table.

    ingest_vendor_a ─┐
                      ├─> normalize_vendor_a ─┐
    ingest_vendor_b ─┘   normalize_vendor_b ──┼─> validate_data
                                               ├─> reconcile_vendors
                                               └─> detect_anomalies ─> load_warehouse
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pendulum

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from airflow.decorators import dag, task

from src import config


@dag(
    dag_id="market_data_pipeline",
    schedule="0 6 * * 1-5",  # weekdays, 6am — after market-data vendors publish EOD files
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["market-data", "data-engineering"],
)
def market_data_pipeline():

    @task()
    def ingest_vendor_a() -> str:
        from src.ingest import ingest_vendor_a as _ingest_a

        files = _ingest_a(config.BREADTH_TICKERS, config.BREADTH_YEARS)
        _ingest_a([config.DEPTH_TICKER], list(range(config.DEPTH_YEAR_START, config.DEPTH_YEAR_END + 1)))
        return f"{len(files)}+ files ingested"

    @task()
    def ingest_vendor_b() -> str:
        from src.ingest import ingest_vendor_b as _ingest_b

        path = _ingest_b()
        return str(path)

    @task()
    def normalize_vendor_a(_: str) -> str:
        from src.normalize import normalize_vendor_a as _norm_a

        df = _norm_a()
        return str(len(df))

    @task()
    def normalize_vendor_b(_: str) -> str:
        from src.normalize import normalize_vendor_b as _norm_b

        df = _norm_b()
        return str(len(df))

    @task()
    def validate_data(_a: str, _b: str) -> dict:
        import pandas as pd

        from src.validate import validate

        a = pd.read_csv(config.PROCESSED_DIR / "vendor_a_normalized.csv")
        b = pd.read_csv(config.PROCESSED_DIR / "vendor_b_normalized.csv")
        report = validate(pd.concat([a, b], ignore_index=True))
        with open(config.RESULTS_DIR / "validation_report.json", "w") as f:
            json.dump(report, f, indent=2, default=str)
        return {"pass_rate_pct": report["pass_rate_pct"], "rows_with_any_failure": report["rows_with_any_failure"]}

    @task()
    def reconcile_vendors(_a: str, _b: str) -> dict:
        import pandas as pd

        from src.reconcile import reconcile

        a = pd.read_csv(config.PROCESSED_DIR / "vendor_a_normalized.csv")
        b = pd.read_csv(config.PROCESSED_DIR / "vendor_b_normalized.csv")
        merged, summary = reconcile(a, b)
        merged.to_csv(config.RESULTS_DIR / "reconciliation_report.csv", index=False)
        with open(config.RESULTS_DIR / "reconciliation_summary.json", "w") as f:
            json.dump(summary, f, indent=2)
        return summary

    @task()
    def detect_anomalies(_a: str) -> dict:
        import pandas as pd

        from src.anomaly import detect_anomalies as _detect

        a = pd.read_csv(config.PROCESSED_DIR / "vendor_a_normalized.csv")
        scored = _detect(a)
        scored.to_csv(config.PROCESSED_DIR / "vendor_a_scored.csv", index=False)
        anomalies = scored[scored["anomaly"]]
        anomalies.to_csv(config.RESULTS_DIR / "anomaly_report.csv", index=False)
        summary = {
            "total_anomalies_flagged": int(scored["anomaly"].sum()),
            "anomalies_by_ticker": scored[scored["anomaly"]]["ticker"].value_counts().to_dict(),
        }
        with open(config.RESULTS_DIR / "anomaly_summary.json", "w") as f:
            json.dump(summary, f, indent=2)
        return summary

    @task()
    def load_warehouse(_: dict) -> dict:
        import pandas as pd

        from src.load_warehouse import load

        scored = pd.read_csv(config.PROCESSED_DIR / "vendor_a_scored.csv")
        result = load(scored)
        return {"row_count": result["row_count"]}

    a_raw = ingest_vendor_a()
    b_raw = ingest_vendor_b()
    a_norm = normalize_vendor_a(a_raw)
    b_norm = normalize_vendor_b(b_raw)

    validated = validate_data(a_norm, b_norm)
    reconciled = reconcile_vendors(a_norm, b_norm)
    anomalies = detect_anomalies(a_norm)
    loaded = load_warehouse(anomalies)

    [validated, reconciled] >> loaded


market_data_pipeline()

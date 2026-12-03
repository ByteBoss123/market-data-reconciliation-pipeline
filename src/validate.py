"""
Data-quality validation on the normalized, canonical-schema table.

Checks applied per row:
  - required fields non-null
  - OHLC internal consistency: low <= open <= high, low <= close <= high
  - volume >= 0
  - no duplicate (ticker, date, source) rows

Failing rows are not silently dropped from the report — every check's
failures are counted and a sample is written out so a human can see
exactly what tripped and why (see results/validation_report.json).
"""
from __future__ import annotations

import json

import pandas as pd

from src import config


def validate(df: pd.DataFrame) -> dict:
    n = len(df)
    checks = {}

    null_mask = df[["date", "ticker", "open", "high", "low", "close", "volume"]].isnull().any(axis=1)
    checks["null_required_fields"] = {
        "failed_rows": int(null_mask.sum()),
        "sample": df[null_mask].head(5).to_dict(orient="records"),
    }

    ohlc_mask = ~(
        (df["low"] <= df["open"]) & (df["open"] <= df["high"])
        & (df["low"] <= df["close"]) & (df["close"] <= df["high"])
        & (df["low"] <= df["high"])
    )
    checks["ohlc_inconsistent"] = {
        "failed_rows": int(ohlc_mask.sum()),
        "sample": df[ohlc_mask].head(5).to_dict(orient="records"),
    }

    vol_mask = df["volume"] < 0
    checks["negative_volume"] = {
        "failed_rows": int(vol_mask.sum()),
        "sample": df[vol_mask].head(5).to_dict(orient="records"),
    }

    dup_mask = df.duplicated(subset=["ticker", "date", "source"], keep=False)
    checks["duplicate_ticker_date_source"] = {
        "failed_rows": int(dup_mask.sum()),
        "sample": df[dup_mask].head(5).to_dict(orient="records"),
    }

    total_failed_rows = int((null_mask | ohlc_mask | vol_mask | dup_mask).sum())
    report = {
        "total_rows": n,
        "rows_with_any_failure": total_failed_rows,
        "pass_rate_pct": round(100 * (n - total_failed_rows) / n, 3) if n else None,
        "checks": checks,
    }
    return report


if __name__ == "__main__":
    a = pd.read_csv(config.PROCESSED_DIR / "vendor_a_normalized.csv")
    b = pd.read_csv(config.PROCESSED_DIR / "vendor_b_normalized.csv")
    combined = pd.concat([a, b], ignore_index=True)
    report = validate(combined)
    with open(config.RESULTS_DIR / "validation_report.json", "w") as f:
        json.dump(report, f, indent=2, default=str)
    print(f"Validated {report['total_rows']} rows, "
          f"{report['rows_with_any_failure']} with at least one failing check "
          f"({report['pass_rate_pct']}% clean).")
    for name, c in report["checks"].items():
        print(f"  {name}: {c['failed_rows']} failed rows")

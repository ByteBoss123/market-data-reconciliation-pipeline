"""
Anomaly detection: flag trading days whose daily log return is a
statistical outlier relative to that ticker's own return distribution
(rolling z-score). This is the "use statistical and ML-based methods to
flag outliers and data breaks" piece of the role — run per-ticker so a
generally volatile name doesn't drown out anomalies in a calmer one.
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd

from src import config


def detect_anomalies(df: pd.DataFrame, z_threshold: float = config.ANOMALY_Z_THRESHOLD) -> pd.DataFrame:
    out = []
    for ticker, g in df.groupby("ticker"):
        g = g.sort_values("date").copy()
        g["log_return"] = np.log(g["close"] / g["close"].shift(1))
        mu, sigma = g["log_return"].mean(), g["log_return"].std()
        g["z_score"] = (g["log_return"] - mu) / sigma
        g["anomaly"] = g["z_score"].abs() > z_threshold
        out.append(g)
    result = pd.concat(out, ignore_index=True)
    return result


if __name__ == "__main__":
    a = pd.read_csv(config.PROCESSED_DIR / "vendor_a_normalized.csv")
    scored = detect_anomalies(a)
    anomalies = scored[scored["anomaly"]].sort_values(["ticker", "date"])
    anomalies.to_csv(config.RESULTS_DIR / "anomaly_report.csv", index=False)

    summary = {
        "z_threshold": config.ANOMALY_Z_THRESHOLD,
        "total_rows_scored": int(len(scored)),
        "total_anomalies_flagged": int(scored["anomaly"].sum()),
        "anomalies_by_ticker": scored[scored["anomaly"]]["ticker"].value_counts().to_dict(),
    }
    with open(config.RESULTS_DIR / "anomaly_summary.json", "w") as f:
        json.dump(summary, f, indent=2)

    print(json.dumps(summary, indent=2))
    print("\nLargest-magnitude flagged moves:")
    top = anomalies.reindex(anomalies["z_score"].abs().sort_values(ascending=False).index).head(15)
    print(top[["date", "ticker", "close", "log_return", "z_score"]].to_string(index=False))

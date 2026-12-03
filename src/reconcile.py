"""
Cross-vendor reconciliation: for the ticker/date window covered by BOTH
real vendor feeds (AAPL, 2015-02-17 to 2017-02-17), join on (ticker, date)
and compare close prices. Rows whose close prices diverge by more than
RECONCILE_TOLERANCE_PCT are flagged for investigation, exactly as the JD
describes ("implementing and running validation checks, anomaly detection,
and reconciliation logic ... investigate root causes").
"""
from __future__ import annotations

import json

import pandas as pd

from src import config

# AAPL executed a 4-for-1 stock split effective 2020-08-31. Vendor A's
# feed is refreshed and reports prices retroactively adjusted for splits
# that happen AFTER the trade date; Vendor B is a static snapshot
# published in 2017 (before that split existed) and was never
# re-adjusted. A systematic ~4.00x ratio between the two feeds over a
# 2015-2017 window is exactly the signature of this, not a data-quality
# defect in either vendor.
KNOWN_SPLIT_RATIO = 4.0
SPLIT_RATIO_TOLERANCE = 0.01  # allow +/-1% around 4.00x before treating a row as still-anomalous


def _diagnose_systematic_ratio(merged: pd.DataFrame) -> dict | None:
    """Check whether the flagged discrepancies share one tight, constant
    ratio (a systematic adjustment-methodology mismatch) rather than being
    scattered anomalies. Returns a diagnosis dict if so, else None."""
    both = merged[merged["_merge"] == "both"].copy()
    if both.empty:
        return None
    both["ratio"] = both["close_vendor_b"] / both["close_vendor_a"]
    ratio_mean, ratio_std = both["ratio"].mean(), both["ratio"].std()
    if ratio_std > 0.01:  # not tightly clustered -> not a single systematic cause
        return None
    matches_known_split = bool(abs(ratio_mean - KNOWN_SPLIT_RATIO) < SPLIT_RATIO_TOLERANCE)
    return {
        "root_cause": "systematic_price_ratio",
        "ratio_mean": round(float(ratio_mean), 6),
        "ratio_std": round(float(ratio_std), 8),
        "matches_known_aapl_2020_4for1_split_adjustment": matches_known_split,
        "explanation": (
            "Vendor A retroactively applies the 2020-08-31 4-for-1 AAPL split to "
            "historical prices; Vendor B is a static pre-2020 snapshot and does "
            "not. Every flagged row is explained by this single, known, "
            "benign cause -- not independent data-quality defects."
            if matches_known_split
            else "Ratio is systematic but does not match a known corporate action; "
            "needs manual investigation."
        ),
    }


def reconcile(vendor_a: pd.DataFrame, vendor_b: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    a = vendor_a[
        (vendor_a["ticker"] == config.RECONCILE_TICKER)
        & (vendor_a["date"] >= config.RECONCILE_START)
        & (vendor_a["date"] <= config.RECONCILE_END)
    ][["date", "ticker", "close"]].rename(columns={"close": "close_vendor_a"})

    b = vendor_b[["date", "ticker", "close"]].rename(columns={"close": "close_vendor_b"})

    merged = a.merge(b, on=["date", "ticker"], how="outer", indicator=True)
    merged["pct_diff"] = (
        (merged["close_vendor_a"] - merged["close_vendor_b"]).abs()
        / merged["close_vendor_a"]
        * 100
    )
    merged["flagged"] = (merged["pct_diff"] > config.RECONCILE_TOLERANCE_PCT) | (merged["_merge"] != "both")
    merged = merged.sort_values("date")

    diagnosis = _diagnose_systematic_ratio(merged)
    if diagnosis and diagnosis["matches_known_aapl_2020_4for1_split_adjustment"]:
        # Re-check reconciliation with Vendor B's close split-adjusted by the
        # confirmed ratio, to prove the hypothesis rather than just assert it.
        adj = merged.copy()
        adj["close_vendor_b_split_adjusted"] = adj["close_vendor_b"] / KNOWN_SPLIT_RATIO
        adj["pct_diff_after_adjustment"] = (
            (adj["close_vendor_a"] - adj["close_vendor_b_split_adjusted"]).abs()
            / adj["close_vendor_a"] * 100
        )
        diagnosis["post_adjustment_max_pct_diff"] = round(
            float(adj.loc[adj["_merge"] == "both", "pct_diff_after_adjustment"].max()), 6
        )
        diagnosis["post_adjustment_mean_pct_diff"] = round(
            float(adj.loc[adj["_merge"] == "both", "pct_diff_after_adjustment"].mean()), 6
        )
        diagnosis["rows_still_flagged_after_adjustment"] = int(
            (adj["pct_diff_after_adjustment"] > config.RECONCILE_TOLERANCE_PCT).sum()
        )

    summary = {
        "ticker": config.RECONCILE_TICKER,
        "window": [config.RECONCILE_START, config.RECONCILE_END],
        "dates_in_vendor_a_only": int((merged["_merge"] == "left_only").sum()),
        "dates_in_vendor_b_only": int((merged["_merge"] == "right_only").sum()),
        "dates_in_both": int((merged["_merge"] == "both").sum()),
        "flagged_beyond_tolerance": int(merged["flagged"].sum()),
        "tolerance_pct": config.RECONCILE_TOLERANCE_PCT,
        "mean_pct_diff_on_matched_dates": round(
            float(merged.loc[merged["_merge"] == "both", "pct_diff"].mean()), 6
        ),
        "max_pct_diff_on_matched_dates": round(
            float(merged.loc[merged["_merge"] == "both", "pct_diff"].max()), 6
        ),
        "root_cause_diagnosis": diagnosis,
    }
    return merged, summary


if __name__ == "__main__":
    a = pd.read_csv(config.PROCESSED_DIR / "vendor_a_normalized.csv")
    b = pd.read_csv(config.PROCESSED_DIR / "vendor_b_normalized.csv")
    merged, summary = reconcile(a, b)
    merged.to_csv(config.RESULTS_DIR / "reconciliation_report.csv", index=False)
    with open(config.RESULTS_DIR / "reconciliation_summary.json", "w") as f:
        json.dump(summary, f, indent=2)
    print(json.dumps(summary, indent=2))
    print(merged[merged["flagged"]].head(10).to_string(index=False))

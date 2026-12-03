"""
Tests for the core pipeline logic. Run with: pytest tests/ -v

These exercise the transformation logic (normalization, validation,
reconciliation, anomaly detection, field mapping) against small,
hand-built fixtures, independent of network access, so they run fast
and don't depend on the upstream GitHub sources being reachable.
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.anomaly import detect_anomalies
from src.reconcile import reconcile
from src.validate import validate
from src.vendor_onboarding import map_columns, propose_mapping_report


def _row(**kw):
    base = {"date": "2024-01-01", "ticker": "TEST", "open": 10.0, "high": 11.0, "low": 9.0,
            "close": 10.5, "volume": 1000, "source": "test"}
    base.update(kw)
    return base


def test_validate_flags_ohlc_inconsistency():
    df = pd.DataFrame([_row(high=12.0, close=11.0), _row(date="2024-01-02", high=9.0, low=8.0, close=10.0)])
    report = validate(df)
    assert report["checks"]["ohlc_inconsistent"]["failed_rows"] == 1


def test_validate_flags_negative_volume():
    report = validate(pd.DataFrame([_row(volume=-5)]))
    assert report["checks"]["negative_volume"]["failed_rows"] == 1


def test_validate_clean_data_passes():
    df = pd.DataFrame([_row(low=9.5), _row(date="2024-01-02", open=10.5, high=11.5, low=10.0, close=11.0, volume=1200)])
    report = validate(df)
    assert report["rows_with_any_failure"] == 0
    assert report["pass_rate_pct"] == 100.0


def _with_window(ticker, start, end, fn):
    import src.config as config
    orig = (config.RECONCILE_TICKER, config.RECONCILE_START, config.RECONCILE_END)
    config.RECONCILE_TICKER, config.RECONCILE_START, config.RECONCILE_END = ticker, start, end
    try:
        return fn()
    finally:
        config.RECONCILE_TICKER, config.RECONCILE_START, config.RECONCILE_END = orig


def test_reconcile_flags_beyond_tolerance():
    a = pd.DataFrame({"date": ["2024-01-01"], "ticker": ["AAPL"], "close": [100.0]})
    b = pd.DataFrame({"date": ["2024-01-01"], "ticker": ["AAPL"], "close": [105.0]})  # 5% off
    _, summary = _with_window("AAPL", "2024-01-01", "2024-01-01", lambda: reconcile(a, b))
    assert summary["flagged_beyond_tolerance"] == 1


def test_reconcile_detects_systematic_split_ratio_root_cause():
    dates = pd.date_range("2024-01-01", periods=10).strftime("%Y-%m-%d")
    a_close = np.linspace(100, 110, 10)
    a = pd.DataFrame({"date": dates, "ticker": "AAPL", "close": a_close})
    b = pd.DataFrame({"date": dates, "ticker": "AAPL", "close": a_close * 4.0})  # exact known-split ratio
    _, summary = _with_window("AAPL", dates[0], dates[-1], lambda: reconcile(a, b))
    diag = summary["root_cause_diagnosis"]
    assert diag is not None
    assert diag["matches_known_aapl_2020_4for1_split_adjustment"] is True
    assert diag["rows_still_flagged_after_adjustment"] == 0


def test_anomaly_detection_flags_large_move():
    dates = pd.date_range("2024-01-01", periods=41).strftime("%Y-%m-%d")
    closes = [100.0]
    for _ in range(39):
        closes.append(closes[-1] * 1.001)
    closes.append(closes[-1] * 0.5)  # -50% crash on the last day
    scored = detect_anomalies(pd.DataFrame({"date": dates, "ticker": "TEST", "close": closes}), z_threshold=3.0)
    assert bool(scored.iloc[-1]["anomaly"]) is True
    assert scored["anomaly"].sum() >= 1


def test_field_mapper_exact_synonym():
    mapping = map_columns(["Date", "AAPL.Close"], {"Date": "date", "AAPL.Close": "close"})
    assert mapping == {"Date": "date", "AAPL.Close": "close"}


def test_field_mapper_fuzzy_high_confidence():
    mapping = map_columns(["PX_LAST", "PX_OPEN"])
    assert mapping["PX_LAST"] == "close"
    assert mapping["PX_OPEN"] == "open"


def test_field_mapper_rejects_low_confidence_match():
    assert map_columns(["completely_unrelated_column_xyz"])["completely_unrelated_column_xyz"] is None


def test_mapping_report_flags_ambiguous_columns_for_review():
    report = propose_mapping_report("test_vendor", ["DATE", "gibberish_zzqq"])
    accepted = {c["vendor_column"]: c["auto_accepted"] for c in report["columns"]}
    assert accepted["DATE"] is True
    assert accepted["gibberish_zzqq"] is False


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v"]))

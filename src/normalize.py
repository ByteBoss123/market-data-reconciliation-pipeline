"""
Normalize raw vendor files into the canonical internal schema:
date, ticker, open, high, low, close, volume, source

Vendor A (Pubmarks) already matches the canonical field names almost
exactly — it only needs a ticker column added (encoded in the filename)
and a source tag.

Vendor B (Plotly demo) has a genuinely different schema: prefixed
column names (AAPL.Open, AAPL.High, ...) plus extra technical-indicator
columns (dn, mavg, up, direction) that aren't part of the canonical
model and must be dropped. This is the realistic "new vendor onboarding"
case the field mapper in vendor_onboarding.py is built to handle
generically; here it's applied concretely to Vendor B.
"""
from __future__ import annotations

import pandas as pd

from src import config
from src.vendor_onboarding import map_columns

VENDOR_A_SYNONYMS = {
    "date": "date",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
}

VENDOR_B_SYNONYMS = {
    "Date": "date",
    "AAPL.Open": "open",
    "AAPL.High": "high",
    "AAPL.Low": "low",
    "AAPL.Close": "close",
    "AAPL.Volume": "volume",
    # AAPL.Adjusted, dn, mavg, up, direction are technical-indicator /
    # adjustment columns outside the canonical OHLCV model -> dropped.
}


def normalize_vendor_a() -> pd.DataFrame:
    frames = []
    for path in sorted((config.RAW_DIR / "vendor_a").glob("*.csv")):
        ticker = path.stem.split("_")[0]
        df = pd.read_csv(path)
        mapping = map_columns(list(df.columns), VENDOR_A_SYNONYMS)
        data_cols = ["date", "open", "high", "low", "close", "volume"]
        df = df.rename(columns=mapping)[data_cols]
        df["ticker"] = ticker
        df["source"] = "vendor_a_pubmarks"
        frames.append(df)
    out = pd.concat(frames, ignore_index=True)
    out["date"] = pd.to_datetime(out["date"]).dt.date.astype(str)
    out = out[config.CANONICAL_COLUMNS]
    dest = config.PROCESSED_DIR / "vendor_a_normalized.csv"
    out.to_csv(dest, index=False)
    return out


def normalize_vendor_b() -> pd.DataFrame:
    path = config.RAW_DIR / "vendor_b" / "aapl_finance_charts.csv"
    df = pd.read_csv(path)
    mapping = map_columns(list(df.columns), VENDOR_B_SYNONYMS)
    keep_source_cols = [c for c in mapping if mapping[c] is not None]
    df = df[keep_source_cols].rename(columns=mapping)
    df["ticker"] = "AAPL"
    df["source"] = "vendor_b_plotly_demo"
    df["date"] = pd.to_datetime(df["date"]).dt.date.astype(str)
    df = df[config.CANONICAL_COLUMNS]
    dest = config.PROCESSED_DIR / "vendor_b_normalized.csv"
    df.to_csv(dest, index=False)
    return df


if __name__ == "__main__":
    a = normalize_vendor_a()
    b = normalize_vendor_b()
    print(f"Vendor A normalized rows: {len(a)}")
    print(f"Vendor B normalized rows: {len(b)}")
    print(a.head(3).to_string(index=False))
    print(b.head(3).to_string(index=False))

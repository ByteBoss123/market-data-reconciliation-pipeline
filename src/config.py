"""
Central configuration: canonical schema, ticker universe, vendor source locations.

Two real, independently-maintained public data sources are used as
stand-ins for "vendor feeds":

  Vendor A (primary feed)  -> Pubmarks/datasets (GitHub)
      Per-ticker, per-calendar-year daily OHLCV CSVs.
      Schema: date, open, high, low, close, volume

  Vendor B (secondary feed) -> plotly/datasets finance-charts-apple.csv (GitHub)
      A long-standing public demo dataset (AAPL, 2015-02-17 to 2017-02-17)
      with a DIFFERENT schema (prefixed columns + technical-indicator
      columns) — a realistic stand-in for "a new vendor's sample file"
      that needs field mapping before it can be reconciled against the
      primary feed.

Both are fetched over plain HTTPS from raw.githubusercontent.com; no API
keys required.
"""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
WAREHOUSE_DIR = PROJECT_ROOT / "data" / "warehouse"
RESULTS_DIR = PROJECT_ROOT / "results"

for d in (RAW_DIR / "vendor_a", RAW_DIR / "vendor_b", PROCESSED_DIR, WAREHOUSE_DIR, RESULTS_DIR):
    d.mkdir(parents=True, exist_ok=True)

WAREHOUSE_PATH = WAREHOUSE_DIR / "market_data.duckdb"

# Canonical internal schema every vendor feed is normalized into.
CANONICAL_COLUMNS = ["date", "ticker", "open", "high", "low", "close", "volume", "source"]

# Breadth run: recent 5 calendar years, several liquid large-cap tickers.
BREADTH_TICKERS = ["AAPL", "MSFT", "NVDA", "TSLA", "META", "GOOG", "NFLX"]
BREADTH_YEARS = [2020, 2021, 2022, 2023, 2024]

# Depth run: AAPL full available history, used for long-horizon anomaly
# detection (captures real historical market events, e.g. 1987, 2008, 2020).
DEPTH_TICKER = "AAPL"
DEPTH_YEAR_START = 1980
DEPTH_YEAR_END = 2024

# Cross-vendor reconciliation window: the date range both vendors cover.
RECONCILE_TICKER = "AAPL"
RECONCILE_START = "2015-02-17"
RECONCILE_END = "2017-02-17"

VENDOR_A_URL_TEMPLATE = (
    "https://raw.githubusercontent.com/Pubmarks/datasets/main/"
    "data/stocks/{ticker}/{year}/ohlcv.csv"
)
VENDOR_B_URL = "https://raw.githubusercontent.com/plotly/datasets/master/finance-charts-apple.csv"

RECONCILE_TOLERANCE_PCT = 1.0  # flag close-price discrepancies beyond this %
ANOMALY_Z_THRESHOLD = 3.5  # z-score on daily log return beyond which a day is flagged

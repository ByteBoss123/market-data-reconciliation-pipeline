"""
Ingestion: pull raw vendor files over HTTPS and persist them unmodified
under data/raw/. Nothing is transformed here — normalization is a
separate, auditable step (see normalize.py).
"""
from __future__ import annotations

import logging
import time
from pathlib import Path

import requests

from src import config

logger = logging.getLogger("ingest")


def _fetch(url: str, dest: Path, retries: int = 3, backoff: float = 1.5) -> bool:
    """GET a URL and write it to dest. Returns False (does not raise) on a
    clean 404 so callers can skip tickers/years that don't exist upstream —
    real vendor feeds have gaps and a production ingester has to tolerate
    that rather than crash the whole run."""
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, timeout=20)
        except requests.RequestException as exc:
            logger.warning("attempt %d/%d failed for %s: %s", attempt, retries, url, exc)
            time.sleep(backoff * attempt)
            continue
        if resp.status_code == 404:
            logger.info("404 (no data) for %s", url)
            return False
        if resp.status_code != 200:
            logger.warning("attempt %d/%d: HTTP %d for %s", attempt, retries, resp.status_code, url)
            time.sleep(backoff * attempt)
            continue
        dest.write_bytes(resp.content)
        logger.info("fetched %s -> %s (%d bytes)", url, dest, len(resp.content))
        return True
    logger.error("giving up on %s after %d attempts", url, retries)
    return False


def ingest_vendor_a(tickers: list[str], years: list[int]) -> list[Path]:
    """Pull Vendor A (Pubmarks) per-ticker/per-year OHLCV CSVs."""
    saved = []
    for ticker in tickers:
        for year in years:
            url = config.VENDOR_A_URL_TEMPLATE.format(ticker=ticker, year=year)
            dest = config.RAW_DIR / "vendor_a" / f"{ticker}_{year}.csv"
            if _fetch(url, dest):
                saved.append(dest)
    if not saved:
        raise RuntimeError("Vendor A ingestion returned zero files — upstream source unreachable?")
    return saved


def ingest_vendor_b() -> Path:
    """Pull Vendor B (Plotly demo dataset) — single file, AAPL only."""
    dest = config.RAW_DIR / "vendor_b" / "aapl_finance_charts.csv"
    ok = _fetch(config.VENDOR_B_URL, dest)
    if not ok:
        raise RuntimeError("Vendor B ingestion failed")
    return dest


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    a_files = ingest_vendor_a(config.BREADTH_TICKERS, config.BREADTH_YEARS)
    ingest_vendor_a([config.DEPTH_TICKER], list(range(config.DEPTH_YEAR_START, config.DEPTH_YEAR_END + 1)))
    b_file = ingest_vendor_b()
    print(f"Vendor A files: {len(a_files)}, Vendor B file: {b_file}")

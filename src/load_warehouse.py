"""
Load the normalized, validated, anomaly-scored data into a DuckDB
warehouse table, partitioned logically by ticker. DuckDB (not a full
Postgres/Snowflake instance) is used here because it's a real embedded
analytical database with no server to stand up — the schema and load
pattern are the same ones that would target a warehouse in production.
"""
from __future__ import annotations

import duckdb
import pandas as pd

from src import config


def load(df: pd.DataFrame) -> dict:
    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    con.execute(
        """
        CREATE OR REPLACE TABLE market_data (
            date DATE,
            ticker VARCHAR,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            close DOUBLE,
            volume BIGINT,
            source VARCHAR,
            log_return DOUBLE,
            z_score DOUBLE,
            anomaly BOOLEAN
        )
        """
    )
    con.register("df_view", df)
    con.execute(
        """
        INSERT INTO market_data
        SELECT
            CAST(date AS DATE), ticker, open, high, low, close, volume, source,
            log_return, z_score, anomaly
        FROM df_view
        """
    )
    con.execute("CREATE INDEX IF NOT EXISTS idx_ticker_date ON market_data(ticker, date)")

    row_count = con.execute("SELECT COUNT(*) FROM market_data").fetchone()[0]
    per_ticker = con.execute(
        "SELECT ticker, COUNT(*) AS n, MIN(date) AS first_date, MAX(date) AS last_date "
        "FROM market_data GROUP BY ticker ORDER BY ticker"
    ).fetchdf()
    con.close()
    return {"row_count": row_count, "per_ticker": per_ticker.to_dict(orient="records")}


if __name__ == "__main__":
    from src.anomaly import detect_anomalies

    a = pd.read_csv(config.PROCESSED_DIR / "vendor_a_normalized.csv")
    scored = detect_anomalies(a)
    result = load(scored)
    print(f"Loaded {result['row_count']} rows into {config.WAREHOUSE_PATH}")
    for row in result["per_ticker"]:
        print(f"  {row['ticker']}: {row['n']} rows, {row['first_date']} -> {row['last_date']}")

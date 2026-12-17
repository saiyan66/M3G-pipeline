"""Build the daily price fact table with company and listing details."""

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from pipelines.config import DIM_TICKER_PATH, FACT_DAILY_PATH, INT_DAILY_METRICS_PATH


DIM_TICKER_COLUMNS = ("ticker", "company_name", "sector", "exchange", "currency")


def build_daily_fact(metrics: pl.DataFrame, tickers: pl.DataFrame) -> pl.DataFrame:
    """Attach one ticker dimension row to each daily metric row."""
    dimension = tickers.select(*DIM_TICKER_COLUMNS)
    missing_tickers = set(metrics["ticker"]) - set(dimension["ticker"])
    if missing_tickers:
        missing = ", ".join(sorted(missing_tickers))
        raise ValueError(f"Ticker dimension is missing entries for: {missing}")

    return (
        metrics.join(dimension, on="ticker", how="left", validate="m:1")
        .sort("ticker", "date")
    )


def run_marts() -> Path:
    """Read daily metrics and the ticker CSV, then publish the daily fact file."""
    if not INT_DAILY_METRICS_PATH.is_file():
        raise FileNotFoundError(f"No metrics file at {INT_DAILY_METRICS_PATH}. Run metrics first.")

    metrics = pl.read_parquet(INT_DAILY_METRICS_PATH)
    tickers = pl.read_csv(
        DIM_TICKER_PATH,
        schema_overrides=dict.fromkeys(DIM_TICKER_COLUMNS, pl.String),
    )
    daily_fact = build_daily_fact(metrics, tickers)

    FACT_DAILY_PATH.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=FACT_DAILY_PATH.parent) as temporary_dir:
        temporary_path = Path(temporary_dir) / FACT_DAILY_PATH.name
        daily_fact.write_parquet(temporary_path)
        temporary_path.replace(FACT_DAILY_PATH)

    return FACT_DAILY_PATH


if __name__ == "__main__":
    print(f"Wrote {run_marts()}")

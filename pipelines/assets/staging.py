"""Clean the raw daily prices for use by downstream transformations."""

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from pipelines.config import RAW_DIR, STG_PRICES_PATH


def stage_prices(raw: pl.DataFrame) -> pl.DataFrame:
    """Return one row per ticker and trading date, keeping the last duplicate."""
    return (
        raw.rename(str.lower)
        .with_columns(pl.col("date").dt.date())
        .select("date", "open", "high", "low", "close", "volume", "ticker")
        .drop_nulls(subset=["ticker", "date"])
        .unique(subset=["ticker", "date"], keep="last")
        .sort("ticker", "date")
    )


def run_staging() -> Path:
    """Read monthly raw files and publish the staged prices as one Parquet file."""
    raw_files = sorted(RAW_DIR.glob("????-??.parquet"))
    if not raw_files:
        raise FileNotFoundError(f"No monthly Parquet files in {RAW_DIR}. Run ingestion first.")

    raw = pl.read_parquet(raw_files)
    staged = stage_prices(raw)

    STG_PRICES_PATH.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=STG_PRICES_PATH.parent) as temporary_dir:
        temporary_path = Path(temporary_dir) / STG_PRICES_PATH.name
        staged.write_parquet(temporary_path)
        temporary_path.replace(STG_PRICES_PATH)

    return STG_PRICES_PATH


if __name__ == "__main__":
    print(f"Wrote {run_staging()}")

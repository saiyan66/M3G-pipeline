"""
Responsibility: Fetch raw OHLCV data from yfinance for all configured
tickers and persist to data/raw/ as monthly Parquet files.
"""

import argparse
import logging
import sys
from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

import polars as pl
import yfinance as yf

if not __package__:
    sys.path.append(str(Path(__file__).resolve().parents[2]))

from pipelines.config import FETCH_PERIOD, RAW_DIR, TICKERS

log = logging.getLogger(__name__)
MARKET_TIMEZONE = ZoneInfo("America/New_York")


def fetch_ticker(ticker: str, *, start: str | None = None) -> pl.DataFrame | None:
    """
    Fetch historical OHLCV data for a single ticker from yfinance
    """
    log.info(f"Fetching {ticker}...")

    try:
        history_range = {"start": start} if start else {"period": FETCH_PERIOD}
        raw = yf.Ticker(ticker).history(auto_adjust=True, **history_range)

        # yfinance returns empty DataFrame if ticker is invalid
        if raw.empty:
            log.warning(f"{ticker}: yfinance returned empty DataFrame")
            return None

        # Convert pandas → Polars, move Date from index to column
        df = pl.from_pandas(raw.reset_index())

        # Add the ticker column — yfinance doesn't include it
        df = df.with_columns(
            pl.lit(ticker).alias("ticker")
        )

        log.info(f"{ticker}: fetched {len(df)} rows "
                 f"({df['Date'].min()} → {df['Date'].max()})")
        return df

    except Exception as e:
        # Catch ANY error — network timeout, Yahoo API change, etc.
        log.error(f"{ticker}: fetch failed — {e}")
        return None


def save_monthly_parquet(
    combined: pl.DataFrame, *, refresh_history: bool = False
) -> dict[str, int]:
    """
    Split combined DataFrame by year-month and save as Parquet files
    """
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    # Determine current year-month for idempotency logic
    current_ym = datetime.now(MARKET_TIMEZONE).strftime("%Y-%m")
    expected_tickers = set(TICKERS)

    written = 0
    skipped = 0
    incomplete = 0

    # Extract all unique year-months present in the data
    year_months = (
        combined
        .with_columns(
            pl.col("Date")
              .dt.strftime("%Y-%m")
              .alias("year_month")
        )
        .select("year_month")
        .unique()
        .sort("year_month")
        .to_series()
        .to_list()
    )

    log.info(f"Found {len(year_months)} distinct months in fetched data")

    for ym in year_months:
        output_path = RAW_DIR / f"{ym}.parquet"
        is_current_month = ym == current_ym
        exists = output_path.exists()

        if exists and not is_current_month and not refresh_history:
            stored_tickers = pl.read_parquet(output_path, columns=["ticker"])
            if expected_tickers.issubset(stored_tickers["ticker"]):
                log.info(f"  SKIP  {ym}.parquet (past month, all tickers present)")
                skipped += 1
                continue

        # Filter to just this month's rows
        month_df = combined.filter(
            pl.col("Date").dt.strftime("%Y-%m") == ym
        )

        missing_tickers = expected_tickers.difference(month_df["ticker"])
        if missing_tickers:
            log.error(f"  INCOMPLETE  {ym}.parquet (missing {', '.join(sorted(missing_tickers))})")
            incomplete += 1
            continue

        # Close the temporary file before Polars opens it on Windows.
        with NamedTemporaryFile(dir=RAW_DIR, suffix=".tmp", delete=False) as temporary_file:
            temporary_path = Path(temporary_file.name)
        try:
            month_df.write_parquet(temporary_path)
            temporary_path.replace(output_path)
        finally:
            temporary_path.unlink(missing_ok=True)

        action = "REFRESH" if exists else "WRITE"
        log.info(f"  {action}  {ym}.parquet  ({len(month_df)} rows)")
        written += 1

    return {"written": written, "skipped": skipped, "incomplete": incomplete}


def run_ingestion(*, refresh_history: bool = False) -> bool:
    """Fetch daily prices, write monthly partitions, and report success."""
    start = None
    if refresh_history:
        stored_months = sorted(RAW_DIR.glob("????-??.parquet"))
        if stored_months:
            start = f"{stored_months[0].stem}-01"

    frames = []
    for ticker in TICKERS:
        frame = fetch_ticker(ticker, start=start)
        if frame is not None:
            frames.append(frame)

    if not frames:
        log.error("No ticker data fetched")
        return False

    combined = pl.concat(frames)
    counts = save_monthly_parquet(combined, refresh_history=refresh_history)
    log.info(
        "Ingestion finished: %s written, %s skipped, %s incomplete",
        counts["written"], counts["skipped"], counts["incomplete"],
    )
    return len(frames) == len(TICKERS) and counts["incomplete"] == 0


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    parser = argparse.ArgumentParser(description="Land daily prices in monthly Parquet files.")
    parser.add_argument(
        "--refresh-history", action="store_true", help="Refetch and rewrite archived months."
    )
    args = parser.parse_args()
    raise SystemExit(0 if run_ingestion(refresh_history=args.refresh_history) else 1)

"""Add per-ticker daily indicators to the staged price history."""

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from pipelines.config import INT_DAILY_METRICS_PATH, STG_PRICES_PATH


RSI_PERIOD = 14
VOLATILITY_WINDOW = 20


def _seed_wilder(change: pl.Expr) -> pl.Expr:
    """Start Wilder's smoothing with the mean of the first 14 changes."""
    count = change.cum_count().over("ticker")
    initial_mean = change.cum_sum().over("ticker") / RSI_PERIOD
    return (
        pl.when(count == RSI_PERIOD).then(initial_mean)
        .when(count > RSI_PERIOD).then(change)
    )


def compute_daily_metrics(staged: pl.DataFrame) -> pl.DataFrame:
    """Keep the staged rows and add indicators based on each ticker's history."""
    close = pl.col("close")
    price = pl.col("_price")
    change = pl.col("_price_change")
    avg_gain = pl.col("_avg_gain")
    avg_loss = pl.col("_avg_loss")

    return (
        staged.sort("ticker", "date")
        .with_columns(pl.when(close.is_finite() & (close > 0)).then(close).alias("_price"))
        .with_columns(
            (price / price.shift(1).over("ticker") - 1).alias("daily_return"),
            price.rolling_mean(window_size=50).over("ticker").alias("sma_50"),
            price.rolling_mean(window_size=200).over("ticker").alias("sma_200"),
            price.diff().over("ticker").alias("_price_change"),
            price.log().diff().over("ticker").alias("_log_return"),
        )
        .with_columns(
            _seed_wilder(change.clip(lower_bound=0)).alias("_avg_gain"),
            _seed_wilder((-change).clip(lower_bound=0)).alias("_avg_loss"),
        )
        .with_columns(
            pl.col("_avg_gain", "_avg_loss")
            .ewm_mean(alpha=1 / RSI_PERIOD, adjust=False, ignore_nulls=True)
            .over("ticker")
        )
        .with_columns(
            pl.when((avg_gain == 0) & (avg_loss == 0))
            .then(50.0)
            .otherwise(100 * avg_gain / (avg_gain + avg_loss))
            .alias("rsi_14"),
            pl.col("_log_return")
            .rolling_std(window_size=VOLATILITY_WINDOW, ddof=1)
            .over("ticker")
            .alias("volatility_20"),
        )
        .drop("_price", "_price_change", "_log_return", "_avg_gain", "_avg_loss")
    )


def run_metrics() -> Path:
    """Read the staged prices and publish the daily metrics as Parquet."""
    if not STG_PRICES_PATH.is_file():
        raise FileNotFoundError(f"No staged prices file at {STG_PRICES_PATH}. Run staging first.")

    staged = pl.read_parquet(STG_PRICES_PATH)
    metrics = compute_daily_metrics(staged)

    INT_DAILY_METRICS_PATH.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=INT_DAILY_METRICS_PATH.parent) as temporary_dir:
        temporary_path = Path(temporary_dir) / INT_DAILY_METRICS_PATH.name
        metrics.write_parquet(temporary_path)
        temporary_path.replace(INT_DAILY_METRICS_PATH)

    return INT_DAILY_METRICS_PATH


if __name__ == "__main__":
    print(f"Wrote {run_metrics()}")

"""Dagster wrappers around the MarketPulse file-based pipeline."""

import dagster as dg

from pipelines.assets.ingestion import run_ingestion
from pipelines.assets.marts import run_marts
from pipelines.assets.metrics import run_metrics
from pipelines.assets.staging import run_staging
from pipelines.config import RAW_DIR


@dg.asset(retry_policy=dg.RetryPolicy(max_retries=2, delay=30))
def raw_prices(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Fetch Yahoo prices and publish the monthly raw files."""
    context.log.info("Fetching daily prices from Yahoo Finance")
    if not run_ingestion():
        raise RuntimeError("Ingestion was incomplete. Check the fetch and monthly write logs.")

    return dg.MaterializeResult(metadata={"directory": dg.MetadataValue.path(str(RAW_DIR))})


@dg.asset(deps=[raw_prices])
def staged_prices() -> dg.MaterializeResult:
    """Clean the raw prices into one row per ticker and trading date."""
    path = run_staging()
    return dg.MaterializeResult(metadata={"path": dg.MetadataValue.path(str(path))})


@dg.asset(deps=[staged_prices])
def daily_metrics() -> dg.MaterializeResult:
    """Calculate the daily indicators from staged prices."""
    path = run_metrics()
    return dg.MaterializeResult(metadata={"path": dg.MetadataValue.path(str(path))})


@dg.asset(deps=[daily_metrics])
def daily_fact() -> dg.MaterializeResult:
    """Join ticker details and publish the table used by Streamlit."""
    path = run_marts()
    return dg.MaterializeResult(metadata={"path": dg.MetadataValue.path(str(path))})


MARKETPULSE_ASSETS = [raw_prices, staged_prices, daily_metrics, daily_fact]

refresh_marketpulse = dg.define_asset_job(
    "refresh_marketpulse",
    selection=dg.AssetSelection.assets(*MARKETPULSE_ASSETS),
)

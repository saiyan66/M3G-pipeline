"""Entry point for the MarketPulse Dagster code location."""

import dagster as dg

from pipelines.jobs import MARKETPULSE_ASSETS, refresh_marketpulse
from pipelines.schedules import weekday_refresh


defs = dg.Definitions(
    assets=MARKETPULSE_ASSETS,
    jobs=[refresh_marketpulse],
    schedules=[weekday_refresh],
)

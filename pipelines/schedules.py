"""Local refresh schedule for MarketPulse."""

import dagster as dg

from pipelines.jobs import refresh_marketpulse


weekday_refresh = dg.ScheduleDefinition(
    name="weekday_refresh",
    job=refresh_marketpulse,
    cron_schedule="0 18 * * 1-5",
    execution_timezone="America/New_York",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)

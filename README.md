# MarketPulse

MarketPulse is a batch ELT project built around daily stock prices. Ingestion lands a copy of the yfinance daily response in monthly Parquet files so later steps can rerun from a local checkpoint.

## Phase 1 — Raw ingestion

Run from the project root in PowerShell using the project virtual environment.

```powershell
& .\venv\Scripts\python.exe -m pipelines.assets.ingestion
```

A regular run requests `FETCH_PERIOD` (`2y`) for each ticker in `pipelines/config.py`. It writes new `data/raw/YYYY-MM.parquet` files, refreshes the current New York month, and skips archived months that already contain every configured ticker. An incomplete archive can be repaired when the source returns every ticker for that month. Before writing a month, ingestion checks that the incoming data contains all configured tickers. If a ticker is missing, the run reports failure and leaves any existing file for that month in place. A file can pass the ticker check with gaps in its trading dates. The first month can begin partway through the month because the request uses a rolling two-year window.

### Raw file contract

Each row is one daily observation for one ticker. `Date` is `Datetime[ns, America/New_York]`, `Open`, `High`, `Low`, and `Close` are adjusted `Float64` values, `Volume` is `Int64`, `Dividends` and `Stock Splits` are `Float64`, and `ticker` is a string. The corporate-action columns can contain nonzero values.

### Adjusted prices and historical refreshes

Ingestion explicitly uses `auto_adjust=True` to keep the adjusted OHLC series and the raw schema. Corporate actions can change historical adjusted prices. Use a full refresh on the first run of each market month so it can pick up any remaining sessions from the month that just closed. You can also refresh after a known corporate-action revision. The refresh requests data from the first day of the oldest stored month, or uses the normal window when there is no archive. [yfinance history documentation](https://ranaroussi.github.io/yfinance/reference/yfinance.price_history.html)

```powershell
& .\venv\Scripts\python.exe -m pipelines.assets.ingestion --refresh-history
```

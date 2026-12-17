from pathlib import Path
from dotenv import load_dotenv
import os

load_dotenv()


PROJECT_ROOT = Path(__file__).parent.parent
DATA_DIR = PROJECT_ROOT / "data"

RAW_DIR = DATA_DIR / "raw"
STAGING_DIR = DATA_DIR / "staging"
INTERMEDIATE_DIR = DATA_DIR / "intermediate"
MARTS_DIR = DATA_DIR / "marts"

STG_PRICES_PATH = STAGING_DIR / "stg_prices.parquet"
INT_DAILY_METRICS_PATH = INTERMEDIATE_DIR / "int_daily_metrics.parquet"
FACT_DAILY_PATH = MARTS_DIR / "fact_daily.parquet"

SEEDS_DIR = PROJECT_ROOT / "seeds"
DIM_TICKER_PATH = SEEDS_DIR / "dim_ticker.csv"


TICKERS = ["AAPL", "MSFT", "GOOGL", "JPM", "TSLA"]


FETCH_PERIOD = "2y"  


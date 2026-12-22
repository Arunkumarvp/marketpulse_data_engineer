import importlib.util
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

_project_root = Path(__file__).resolve().parents[3]
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from ingestion.providers.indianapi.market_data import fetch_stock


def _load_save_raw_data():
    raw_data_path = _project_root / "data-lake" / "bronze" / "raw_data.py"
    spec = importlib.util.spec_from_file_location("data_lake.bronze.raw_data", raw_data_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load raw_data module from {raw_data_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.save_raw_data


save_raw_data = _load_save_raw_data()



watchlist = [
    "RELIANCE",
    "TCS",
    "INFY",
    "HDFCBANK",
    "ICICIBANK",
    "HINDUNILVR",
    "KOTAKBANK",
    "SBIN",
    "BAJFINANCE",
    "BHARTIARTL",
    "ITC",
    "ASIANPAINT",
    "HCLTECH",
    "MARUTI",
    "LT",
    "AXISBANK",
    "WIPRO",
    "SUNPHARMA",
    "TITAN",
    "ULTRACEMCO",
    "NESTLEIND",
    "TECHM",
    "POWERGRID",
    "ADANIPORTS",
    "JSWSTEEL",
    "GRASIM",
    "DIVISLAB",
    "COALINDIA",
    "BAJAJFINSV",
    "DRREDDY",
    "SBILIFE",
    "HDFCLIFE",
    "TATASTEEL",
    "CIPLA",
    "BRITANNIA",
    "EICHERMOT",
    "HEROMOTOCO",
    "INDUSINDBK",
    "SHREECEM",
    "BPCL",
    "M&M",
    "VEDL",
    "TATAMOTORS",
    "HDFCAMC",
    "ICICIPRULI",
    "ADANIGREEN",
    "ADANITRANS",
    "ADANIENT",
    "ADANIPOWER",
    "ADANIGAS",
]

polling_interval = 300  # seconds


logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

def ingest_live_stock_data():
    while True:
        for symbol in watchlist:
            try:
                stock_data = fetch_stock(symbol)
                timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                filename = f"{symbol}_{timestamp}.json"
                save_raw_data(stock_data, filename)
            except Exception as e:
                logger.error(f"Error fetching data for {symbol}: {e}")
        time.sleep(polling_interval)
        
    
    
    
def run():
    logger.info("Starting live stock data ingestion...")
    ingest_live_stock_data()
    
    
if __name__ == "__main__":
    run()





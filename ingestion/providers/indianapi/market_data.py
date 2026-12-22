import sys
from pathlib import Path

if __package__ in (None, ""):
    _project_root = str(Path(__file__).resolve().parents[3])
    if _project_root not in sys.path:
        sys.path.insert(0, _project_root)

from ingestion.providers.indianapi.client import IndianAPIClient


def fetch_stock(symbol):
    with IndianAPIClient() as client:
        return client.get_stock_data(symbol)

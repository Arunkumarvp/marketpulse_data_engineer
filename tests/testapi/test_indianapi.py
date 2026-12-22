import json
import os
from pathlib import Path

import requests
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_PATH = PROJECT_ROOT / "ingestion" / "providers" / "indianapi" / ".env"
RESPONSE_PATH = Path(__file__).resolve().parent / "response.json"

load_dotenv(PROJECT_ROOT / ".env")
load_dotenv(dotenv_path=ENV_PATH)

BASE_URL = (os.getenv("INDIANAPI_BASE_URL") or "https://stock.indianapi.in").strip()

API_KEY = (os.getenv("INDIANAPI_API_KEY") or "").strip()
if not API_KEY:
    raise RuntimeError("INDIANAPI_API_KEY environment variable is not set")

endpoints = {
    "stock_data": "/stock",
    "trending": "/trending",
    "NSE_most_active": "/NSE_most_active",
    "BSE_most_active": "/BSE_most_active",
}

response = requests.get(
    f"{BASE_URL.rstrip('/')}{endpoints['stock_data']}",
    headers={"X-Api-Key": API_KEY},
    params={"name": "Reliance Industries"},
    timeout=20,
)

print("HTTP Status:", response.status_code)
print("Response:")

try:
    response_data = response.json()
    with open(RESPONSE_PATH, "w", encoding="utf-8") as f:
        json.dump(response_data, f, indent=2, ensure_ascii=False)
    print(f"Response written to {RESPONSE_PATH}")
except ValueError:
    with open(RESPONSE_PATH, "w", encoding="utf-8") as f:
        f.write(response.text)
    print(f"Response is not valid JSON; raw response written to {RESPONSE_PATH}")
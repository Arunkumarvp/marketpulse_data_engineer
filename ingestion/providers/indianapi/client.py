import os
from pathlib import Path

import requests
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[3]

load_dotenv(PROJECT_ROOT / ".env")
load_dotenv(Path(__file__).resolve().parent / ".env")

BASE_URL = (os.getenv("INDIANAPI_BASE_URL") or "https://stock.indianapi.in").strip()


class IndianAPIError(Exception):
    pass


class IndianAPIClient:

    def __init__(self, api_key=None, base_url=None, timeout=20):

        raw_api_key = api_key if api_key is not None else os.getenv("INDIANAPI_API_KEY")
        self.api_key = (raw_api_key or "").strip()

        if not self.api_key:
            raise ValueError("INDIANAPI_API_KEY is missing")

        raw_base_url = (
            base_url
            if base_url is not None
            else (os.getenv("INDIANAPI_BASE_URL") or BASE_URL)
        )
        self.base_url = (raw_base_url or "").strip().rstrip("/")

        if not self.base_url or not self.base_url.startswith(("http://", "https://")):
            raise ValueError("INDIANAPI_BASE_URL is missing or invalid")

        self.session = requests.Session()
        self.session.headers.update({
            "X-API-Key": self.api_key,
            "Accept": "application/json"
        })

        self.timeout = timeout

    def get(self, endpoint, params=None):

        url = f"{self.base_url}/{endpoint.lstrip('/')}"

        try:
            response = self.session.get(
                url,
                params=params,
                timeout=self.timeout
            )

            if not response.ok:
                raise IndianAPIError(
                    f"HTTP {response.status_code}: "
                    f"{response.text[:300]}"
                )

            try:
                data = response.json()
            except ValueError as exc:
                raise IndianAPIError(
                    "Provider returned invalid JSON"
                ) from exc

            if isinstance(data, dict) and (data.get("error") or data.get("status") == "error"):
                raise IndianAPIError(str(data.get("message") or data.get("error")))

            return data

        except requests.RequestException as exc:
            raise IndianAPIError(str(exc)) from exc

    def get_stock_data(self, symbol):

        if not symbol or not symbol.strip():
            raise ValueError("Stock symbol is required")

        return self.get(
            "stock",
            params={"name": symbol.strip()}
        )

    def close(self):
        self.session.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

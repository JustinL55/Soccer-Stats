from __future__ import annotations

from datetime import date
from typing import Any

import requests

BASE_URL = "https://api.football-data.org/v4"
SOURCE_SYSTEM = "FOOTBALL_DATA"


class FootballDataClient:
    def __init__(self, api_key: str, timeout_s: int = 30) -> None:
        self._api_key = api_key
        self._timeout_s = timeout_s

    def _get(self, endpoint: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        response = requests.get(
            f"{BASE_URL}{endpoint}",
            params=params or {},
            headers={"X-Auth-Token": self._api_key},
            timeout=self._timeout_s,
        )
        payload: dict[str, Any] = {}
        try:
            payload = response.json()
        except ValueError:
            payload = {"raw_text": response.text}

        return {
            "source_system": SOURCE_SYSTEM,
            "endpoint": endpoint,
            "request_params": params or {},
            "http_status": response.status_code,
            "payload": payload,
        }

    def get_competitions(self) -> dict[str, Any]:
        return self._get("/competitions")

    def get_matches_between(self, date_from: date, date_to: date) -> dict[str, Any]:
        return self._get(
            "/matches",
            {
                "dateFrom": date_from.isoformat(),
                "dateTo": date_to.isoformat(),
            },
        )

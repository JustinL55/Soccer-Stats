from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str
    football_data_api_key: str
    backfill_seasons: int = 5
    revision_window_days: int = 14
    lookback_days: int = 7
    lookahead_days: int = 2


def load_settings() -> Settings:
    database_url = os.getenv("DATABASE_URL", "")
    football_data_api_key = os.getenv("FOOTBALL_DATA_API_KEY", "")
    if not database_url:
        raise ValueError("DATABASE_URL is required")
    if not football_data_api_key:
        raise ValueError("FOOTBALL_DATA_API_KEY is required")

    return Settings(
        database_url=database_url,
        football_data_api_key=football_data_api_key,
        backfill_seasons=int(os.getenv("BACKFILL_SEASONS", "5")),
        revision_window_days=int(os.getenv("REVISION_WINDOW_DAYS", "14")),
        lookback_days=int(os.getenv("LOOKBACK_DAYS", "7")),
        lookahead_days=int(os.getenv("LOOKAHEAD_DAYS", "2")),
    )

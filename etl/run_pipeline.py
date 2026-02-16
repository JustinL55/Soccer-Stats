from __future__ import annotations

from datetime import date, timedelta

from etl.common.config import load_settings
from etl.common.db import get_conn
from etl.extract.football_data import FootballDataClient, SOURCE_SYSTEM
from etl.load_raw.api_responses import insert_raw_response
from etl.transform_core.bootstrap import (
    upsert_competitions_from_payload,
    upsert_matches_snapshot,
)


def run() -> None:
    settings = load_settings()
    client = FootballDataClient(settings.football_data_api_key)

    date_from = date.today() - timedelta(days=settings.lookback_days)
    date_to = date.today() + timedelta(days=settings.lookahead_days)

    competitions_record = client.get_competitions()
    matches_record = client.get_matches_between(date_from=date_from, date_to=date_to)

    with get_conn(settings.database_url) as conn:
        insert_raw_response(conn, competitions_record)
        insert_raw_response(conn, matches_record)

        competitions = upsert_competitions_from_payload(conn, SOURCE_SYSTEM, competitions_record["payload"])
        matches = upsert_matches_snapshot(conn, SOURCE_SYSTEM, matches_record["payload"])

    print(f"Loaded competitions: {competitions}")
    print(f"Loaded matches: {matches}")


if __name__ == "__main__":
    run()

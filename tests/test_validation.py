from pathlib import Path
import json

import pandas as pd

import build_historical
import fetch_kalshi
import validate_dataset

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "dataset_v0_1" / "validation_report.json"


def test_validation_report_schema_and_verified_counts():
    report = json.loads(REPORT.read_text())
    assert report["dataset"] == "dataset_v0_1"
    assert report["failed_checks"] == []
    summary = report["build_summary"]
    matching = report["checks"]["fixture_matching"]
    kalshi = report["checks"]["kalshi_local"]
    lag = report["checks"]["cross_venue_reaction_lag"]["goals"]

    assert summary["matches"] == 278
    assert matching["matched_all_three"] == 278
    assert matching["matched_polymarket"] == 278
    assert matching["matched_kalshi"] == 278
    assert matching["by_competition"] == {"epl": 170, "ucl": 108}
    assert summary["match_events"] == 7545
    assert summary["polymarket_observations"] == 738004
    assert kalshi["kalshi_trades"] == 6323252
    assert lag["n"] == 600
    assert lag["median_kalshi_lead_s"] == 3.418
    assert lag["share_kalshi_first"] == 0.985

    for name in (
        "duplicate_ids",
        "monotonic_timestamps",
        "score_reconciliation",
        "settlement_agreement",
        "null_not_zero",
        "joined_timeline_public",
    ):
        assert report["checks"][name]["pass"] is True


def test_dup_count_detects_repeated_ids():
    assert validate_dataset.dup_count(pd.Series(["a", "b", "c"])) == 0
    assert validate_dataset.dup_count(pd.Series(["a", "b", "a"])) == 1


def test_matching_helpers():
    assert build_historical.kalshi_date("KXEPLGAME-26DEC27CRYARS") == "2026-12-27"
    assert build_historical.norm("Paris Saint-Germain FC") == "psg"
    assert build_historical.split_title("Crystal Palace vs. Arsenal", " vs. ") == (
        "Crystal Palace",
        "Arsenal",
    )
    assert build_historical.sim("Arsenal", "Arsenal") == 1.0
    assert build_historical.sim("Arsenal", "Chelsea") < 0.8


def test_public_table_schemas_round_trip(tmp_path):
    matches = pd.DataFrame(
        [
            {
                "match_id": "soccer:epl:2026-27:espn:1",
                "competition": "epl",
                "season": "2026-27",
                "kickoff_utc": pd.Timestamp("2026-12-27T19:00:00Z"),
                "home_team": "Crystal Palace",
                "away_team": "Arsenal",
                "home_score": 1,
                "away_score": 1,
                "espn_event_id": "401878735",
                "polymarket_event_slug": "epl-cry-ars-2026-12-27",
                "kalshi_event_ticker": "KXEPLGAME-26DEC27CRYARS",
                "kalshi_market_tickers": json.dumps(
                    {"home": "HOME", "draw": "DRAW", "away": "AWAY"}
                ),
                "match_confidence": 0.95,
            }
        ]
    )
    events = pd.DataFrame(
        [
            {
                "match_id": "soccer:epl:2026-27:espn:1",
                "event_id": "e1",
                "event_seq": 0,
                "timestamp_utc": pd.Timestamp("2026-12-27T19:10:00Z"),
                "event_type": "goal",
                "team": "Crystal Palace",
                "scoring_play": True,
                "var_mentioned": False,
                "score_home_after": 1,
                "score_away_after": 0,
            }
        ]
    )
    observations = pd.DataFrame(
        [
            {
                "match_id": "soccer:epl:2026-27:espn:1",
                "venue": "polymarket",
                "observation_type": "trade",
                "outcome": "home",
                "contract_id": "cond-home",
                "timestamp_utc": pd.Timestamp("2026-12-27T19:10:04Z"),
                "timestamp_precision": "second",
                "yes_price": 0.61,
                "size": 12.0,
                "yes_bid": pd.NA,
                "yes_ask": pd.NA,
                "taker_side": "BUY:Yes",
                "source_id": "0xabc",
            }
        ]
    )

    public = tmp_path / "public"
    public.mkdir()
    matches.to_parquet(public / "matches.parquet", index=False)
    events.to_parquet(public / "match_events.parquet", index=False)
    observations.to_parquet(public / "polymarket_observations.parquet", index=False)

    loaded_matches = pd.read_parquet(public / "matches.parquet")
    loaded_events = pd.read_parquet(public / "match_events.parquet")
    loaded_obs = pd.read_parquet(public / "polymarket_observations.parquet")

    required_match_cols = {
        "match_id",
        "competition",
        "season",
        "kickoff_utc",
        "home_team",
        "away_team",
        "espn_event_id",
        "polymarket_event_slug",
        "kalshi_event_ticker",
        "kalshi_market_tickers",
    }
    required_event_cols = {
        "match_id",
        "event_id",
        "event_seq",
        "timestamp_utc",
        "event_type",
        "scoring_play",
        "score_home_after",
        "score_away_after",
    }
    required_obs_cols = set(fetch_kalshi.OBS_COLS)

    assert required_match_cols <= set(loaded_matches.columns)
    assert required_event_cols <= set(loaded_events.columns)
    assert required_obs_cols <= set(loaded_obs.columns)
    assert loaded_obs.yes_price.between(0, 1).all()
    assert loaded_matches.kalshi_event_ticker.notna().all()
    assert validate_dataset.dup_count(loaded_matches.match_id) == 0


def test_joined_timeline_is_backward_asof():
    events = pd.DataFrame(
        [
            {
                "match_id": "m1",
                "event_id": "e1",
                "event_seq": 0,
                "timestamp_utc": pd.Timestamp("2026-12-27T19:10:00Z"),
                "event_type": "goal",
                "period": 1,
                "clock_display": "10'",
                "score_home_after": 1,
                "score_away_after": 0,
            }
        ]
    )
    obs = pd.DataFrame(
        [
            {
                "match_id": "m1",
                "venue": "polymarket",
                "observation_type": "trade",
                "outcome": "home",
                "contract_id": "c1",
                "timestamp_utc": pd.Timestamp("2026-12-27T19:09:50Z"),
                "timestamp_precision": "second",
                "yes_price": 0.40,
                "size": 1.0,
                "yes_bid": pd.NA,
                "yes_ask": pd.NA,
                "taker_side": "BUY:Yes",
                "source_id": "before",
            },
            {
                "match_id": "m1",
                "venue": "polymarket",
                "observation_type": "trade",
                "outcome": "home",
                "contract_id": "c1",
                "timestamp_utc": pd.Timestamp("2026-12-27T19:10:05Z"),
                "timestamp_precision": "second",
                "yes_price": 0.70,
                "size": 1.0,
                "yes_bid": pd.NA,
                "yes_ask": pd.NA,
                "taker_side": "BUY:Yes",
                "source_id": "after",
            },
        ]
    )
    joined = build_historical.joined_timeline(obs, events)
    before = joined[joined.source_id == "before"].iloc[0]
    after = joined[joined.source_id == "after"].iloc[0]
    assert pd.isna(before.last_event_timestamp_utc)
    assert after.last_event_id == "e1"
    assert after.last_event_timestamp_utc <= after.timestamp_utc


def test_gitignore_excludes_local_and_raw_artifacts():
    text = (ROOT / ".gitignore").read_text()
    for pattern in (
        ".venv/",
        "cache/",
        "dataset_v0_1/local_kalshi/",
        "*.parquet",
        "live_capture/data/",
        "live_capture/smoke_test/",
        "v0_2/espn_cache/",
        "*.log",
        "local_kalshi/",
    ):
        assert pattern in text

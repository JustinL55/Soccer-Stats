"""Unit tests for the Track B live capture recorder (offline; no network)."""
import json
import sys
from pathlib import Path

import pyarrow.parquet as pq
import pytest

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))

from lc_common import best_candidate, kalshi_date, norm, parse_utc, split_title  # noqa: E402
from discovery import load_registry, select_leagues, poly_tokens, kalshi_tickers  # noqa: E402
from books import Book, PolymarketState, kalshi_book_row  # noqa: E402
from espn_live import parse_summary  # noqa: E402
from writer import MatchStore  # noqa: E402

MATCH = {
    "league": "epl", "espn_league": "eng.1", "espn_event_id": "401879192",
    "match_id": "soccer:epl:espn:401879192", "kickoff_utc": "2026-12-29T20:15:00.000Z",
    "home_team": "Everton", "away_team": "Manchester City",
    "polymarket_event_slug": "epl-eve-mac-2026-12-29",
    "polymarket": {"home": {"yes_token": "H"}, "draw": {"yes_token": "D"}, "away": {"yes_token": "A"}},
    "kalshi_event_ticker": "KXEPLGAME-26DEC29EVEMCI",
    "kalshi": {"home": {"ticker": "KXEPLGAME-26DEC29EVEMCI-EVE"}},
}


def test_registry_is_league_agnostic():
    reg = load_registry()
    assert {"epl", "ucl"} <= set(reg)
    for k, v in reg.items():
        assert {"espn", "poly_series", "kalshi_series", "poly_slug_prefix"} <= set(v), k
    assert set(select_leagues(reg, "enabled")) == {k for k, v in reg.items() if v.get("enabled", True)}
    assert set(select_leagues(reg, "laliga,seriea")) == {"laliga", "seriea"}
    assert set(select_leagues(reg, "all")) == set(reg)
    with pytest.raises(SystemExit):
        select_leagues(reg, "nope")


def test_name_normalization_and_dates():
    assert norm("Brighton & Hove Albion FC") == "brighton and hove albion"
    assert norm("Paris Saint-Germain") == "psg"
    assert kalshi_date("KXEPLGAME-26DEC29EVEMCI") == "2026-12-29"
    assert kalshi_date("KXUCLGAME-27JAN19AVLBVB") == "2027-01-19"
    assert split_title("Reg Time: PSG vs Arsenal", " vs ") == ("PSG", "Arsenal")
    assert parse_utc("2026-12-29T19:30Z").isoformat() == "2026-12-29T19:30:00+00:00"


def test_fixture_matching_orientation():
    items = [{"title": "Everton vs Manchester City", "t": "KXEPLGAME-26DEC29EVEMCI"},
             {"title": "Tottenham vs Brighton", "t": "KXEPLGAME-26DEC29TOTBRI"}]
    b = best_candidate("2026-12-29", ["Everton"], ["Manchester City"], items,
                       lambda k: split_title(k["title"], " vs "), lambda k: kalshi_date(k["t"]))
    assert b["ok"] and b["item"]["t"] == "KXEPLGAME-26DEC29EVEMCI"
    swapped = best_candidate("2026-12-29", ["Manchester City"], ["Everton"], items,
                             lambda k: split_title(k["title"], " vs "), lambda k: kalshi_date(k["t"]))
    assert not swapped["ok"]  # reversed home/away is rejected
    wrong_day = best_candidate("2027-01-10", ["Everton"], ["Manchester City"], items,
                               lambda k: split_title(k["title"], " vs "), lambda k: kalshi_date(k["t"]))
    assert wrong_day is None


def test_poly_tokens_and_kalshi_tickers_outcomes():
    p = {"title": "Everton FC vs. Manchester City FC", "markets": [
        {"slug": "epl-eve-mac-2026-12-29-eve", "sportsMarketType": "moneyline", "groupItemTitle": "Everton FC",
         "question": "Will Everton FC win?", "clobTokenIds": json.dumps(["h1", "h2"])},
        {"slug": "epl-eve-mac-2026-12-29-draw", "sportsMarketType": "moneyline", "groupItemTitle": "Draw (Everton FC vs. Manchester City FC)",
         "question": "Will it end in a draw?", "clobTokenIds": json.dumps(["d1", "d2"])},
        {"slug": "epl-eve-mac-2026-12-29-mac", "sportsMarketType": "moneyline", "groupItemTitle": "Manchester City FC",
         "question": "Will Manchester City FC win?", "clobTokenIds": json.dumps(["a1", "a2"])},
        {"slug": "epl-eve-mac-2026-12-29-total", "sportsMarketType": "totals", "groupItemTitle": "O/U 2.5",
         "clobTokenIds": json.dumps(["x", "y"])},
    ]}
    t = poly_tokens(p)
    assert t["home"]["yes_token"] == "h1" and t["draw"]["yes_token"] == "d1" and t["away"]["yes_token"] == "a1"
    k = kalshi_tickers({"title": "Everton vs Manchester City"}, [
        {"ticker": "E-EVE", "yes_sub_title": "Everton"},
        {"ticker": "E-TIE", "yes_sub_title": "Tie"},
        {"ticker": "E-MCI", "yes_sub_title": "Manchester City"},
    ])
    assert k["home"]["ticker"] == "E-EVE" and k["draw"]["ticker"] == "E-TIE" and k["away"]["ticker"] == "E-MCI"


def test_polymarket_book_and_price_change_rows():
    st = PolymarketState(MATCH)
    snap = {"event_type": "book", "asset_id": "H", "timestamp": "1798526210629", "seq": 5,
            "bids": [{"price": "0.16", "size": "100"}, {"price": "0.17", "size": "50"}],
            "asks": [{"price": "0.19", "size": "70"}, {"price": "0.18", "size": "20"}],
            "last_trade_price": "0.17"}
    rows = st.handle(snap, "2026-12-29T06:36:50.700Z")
    assert len(rows) == 1
    r = rows[0]
    assert (r["yes_bid"], r["yes_bid_size"], r["yes_ask"], r["yes_ask_size"]) == (0.17, 50.0, 0.18, 20.0)
    assert r["outcome"] == "home" and r["last_price"] == 0.17
    assert r["feed_seen_utc"] == "2026-12-29T06:36:50.700Z"
    # Level removal at the best bid exposes the next level; untracked (NO) token ignored.
    pc = {"event_type": "price_change", "timestamp": "1798526211000", "price_changes": [
        {"asset_id": "H", "price": "0.17", "size": "0", "side": "BUY", "seq": 6},
        {"asset_id": "NO_TOKEN", "price": "0.83", "size": "10", "side": "SELL"},
    ]}
    rows = st.handle(pc, "2026-12-29T06:36:51.030Z")
    assert len(rows) == 1 and rows[0]["yes_bid"] == 0.16 and rows[0]["yes_ask"] == 0.18
    tr = {"event_type": "last_trade_price", "asset_id": "H", "price": "0.18", "size": "12", "side": "BUY",
          "timestamp": "1798526211500"}
    rows = st.handle(tr, "2026-12-29T06:36:51.530Z")
    assert rows[0]["trade_price"] == 0.18 and rows[0]["trade_size"] == 12.0 and rows[0]["last_price"] == 0.18
    assert st.handle({"event_type": "new_market", "slug": "nba-x"}, "2026-12-29T06:36:52Z") == []
    assert json.loads(rows[0]["depth_top5_json"])["bids"][0][0] == 0.16


def test_kalshi_orderbook_parsing_fp_and_cents():
    payload = {"orderbook_fp": {"yes_dollars": [["0.1500", "10"], ["0.1700", "55363.40"]],
                                "no_dollars": [["0.8000", "5"], ["0.8200", "112138.71"]]}}
    r = kalshi_book_row(MATCH, "home", "T", payload, "2026-12-29T06:40:01.074Z", "2026-12-29T06:40:00.900Z", 150.0, 200)
    assert r["yes_bid"] == 0.17 and r["yes_bid_size"] == 55363.40
    assert r["yes_ask"] == 0.18 and r["yes_ask_size"] == 112138.71
    assert r["spread"] == pytest.approx(0.01)
    d = json.loads(r["depth_top5_json"])
    assert d["yes_asks"][0] == [0.18, 112138.71]
    legacy = {"orderbook": {"yes": [[15, 10], [17, 20]], "no": [[82, 7]]}}
    r2 = kalshi_book_row(MATCH, "home", "T", legacy, "x", "y", None, 200)
    assert r2["yes_bid"] == 0.17 and r2["yes_ask"] == 0.18
    empty = kalshi_book_row(MATCH, "home", "T", {"orderbook_fp": {"yes_dollars": [], "no_dollars": []}}, "x", "y", None, 200)
    assert empty["yes_bid"] is None and empty["yes_ask"] is None


def _summary(stats_home, status_state="in"):
    return {
        "header": {"competitions": [{"status": {"type": {"name": "STATUS_FIRST_HALF", "state": status_state, "completed": False},
                                               "period": 1, "displayClock": "23'", "clock": 1380},
                                     "competitors": [
                                         {"homeAway": "home", "score": "1", "team": {"displayName": "Everton"}},
                                         {"homeAway": "away", "score": "0", "team": {"displayName": "Manchester City"}}]}]},
        "boxscore": {"teams": [
            {"homeAway": "home", "team": {"displayName": "Everton"}, "statistics": stats_home},
            {"homeAway": "away", "team": {"displayName": "Manchester City"},
             "statistics": [{"name": "totalShots", "displayValue": "4"}, {"name": "possessionPct", "displayValue": "61.2"}]}]},
        "keyEvents": [{"type": {"text": "Goal"}, "clock": {"displayValue": "12'"}, "wallclock": "2026-12-29T20:27:10Z"}],
    }


def test_espn_live_stats_parsing():
    live = [{"name": "totalShots", "displayValue": "3"}, {"name": "shotsOnTarget", "displayValue": "2"},
            {"name": "possessionPct", "displayValue": "38.8"}, {"name": "wonCorners", "displayValue": "1"},
            {"name": "foulsCommitted", "displayValue": "5"}, {"name": "yellowCards", "displayValue": "1"},
            {"name": "redCards", "displayValue": "0"}, {"name": "saves", "displayValue": "3"}]
    r = parse_summary(MATCH, _summary(live), "2026-12-29T20:38:00.000Z", "2026-12-29T20:37:59.400Z", 600.0, 200)
    assert (r["home_score"], r["away_score"], r["period"], r["display_clock"]) == (1, 0, 1, "23'")
    assert r["home_shots"] == 3 and r["away_shots"] == 4 and r["home_shots_on_target"] == 2
    assert r["home_possession_pct"] == 38.8 and r["away_possession_pct"] == 61.2
    assert r["home_corners"] == 1 and r["home_fouls"] == 5 and r["home_saves"] == 3 and r["home_red_cards"] == 0
    assert r["last_key_event_type"] == "Goal" and r["match_stats_available"] is True
    s = _summary([{"name": "goalDifference", "displayValue": "-7"}], "pre")
    s["boxscore"]["teams"][1]["statistics"] = [{"name": "totalGoals", "displayValue": "30"}]
    pre = parse_summary(MATCH, s, "a", "b", 1.0, 200)
    assert pre["match_stats_available"] is False and pre["home_shots"] is None


def test_writer_separates_public_and_local_kalshi(tmp_path):
    store = MatchStore(tmp_path, MATCH)
    st = PolymarketState(MATCH)
    for row in st.handle({"event_type": "book", "asset_id": "A", "bids": [{"price": "0.6", "size": "1"}],
                          "asks": [{"price": "0.61", "size": "2"}]}, "2026-12-29T06:40:01.086Z"):
        store.poly.append(row)
    store.kalshi.append(kalshi_book_row(MATCH, "home", "T", {"orderbook_fp": {"yes_dollars": [["0.17", "1"]], "no_dollars": [["0.82", "1"]]}},
                                        "2026-12-29T06:40:01.074Z", "s", 1.0, 200))
    store.espn.append(parse_summary(MATCH, _summary([]), "2026-12-29T06:40:01.256Z", "s", 1.0, 200))
    paths = store.compact_all()
    pub = store.dir / "public"
    assert (pub / "polymarket_orderbook.parquet").exists() and (pub / "espn_live_stats.parquet").exists()
    assert (store.dir / "local_kalshi" / "kalshi_orderbook.parquet").exists()
    assert not list(pub.rglob("*kalshi*"))
    t = pq.read_table(pub / "polymarket_orderbook.parquet").to_pandas()
    assert len(t) == 1 and t.loc[0, "yes_bid"] == 0.6 and t.loc[0, "yes_ask"] == 0.61
    assert t.loc[0, "feed_seen_utc"].endswith("Z")
    assert set(paths) == {"polymarket_orderbook", "espn_live_stats", "kalshi_orderbook"}
    # Restarting a writer continues part numbering instead of overwriting.
    store2 = MatchStore(tmp_path, MATCH)
    assert store2.poly.part_no >= 1


def test_book_depth_sorted():
    b = Book()
    b.load_snapshot([{"price": "0.1", "size": "1"}, {"price": "0.3", "size": "2"}],
                    [{"price": "0.5", "size": "1"}, {"price": "0.4", "size": "2"}])
    d = json.loads(b.depth())
    assert [x[0] for x in d["bids"]] == [0.3, 0.1] and [x[0] for x in d["asks"]] == [0.4, 0.5]

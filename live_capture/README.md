# Track B: live soccer capture

Records, for each match, three streams stamped with our own UTC receive time (`feed_seen_utc`):

| Stream | Source | Cadence | Output |
|---|---|---|---|
| Polymarket order book + trades | public CLOB WebSocket `wss://ws-subscriptions-clob.polymarket.com/ws/market` (YES tokens for home/draw/away), plus a REST `/book` heartbeat | real time; heartbeat every 30 s | `public/polymarket_orderbook.parquet` |
| ESPN live state + box score | `site.api.espn.com/.../soccer/<league>/summary?event=<id>` | every 15 s | `public/espn_live_stats.parquet` |
| Kalshi order book | public REST `GET /markets/<ticker>/orderbook` (no key). Kalshi's WebSocket requires authentication (HTTP 401 without a token), so REST polling is used | every 1.5 s per market | `local_kalshi/kalshi_orderbook.parquet` |

`local_kalshi/` is kept separate because Kalshi's terms restrict redistribution. Do not upload it to Hugging Face.

## Layout per match

```
data/<league>/<YYYYMMDD>_<espn_event_id>_<Home>_vs_<Away>/
  manifest.json                         fixture, venue ids/tokens/tickers, capture stats
  public/polymarket_orderbook.parquet   (+ .jsonl and part files)
  public/espn_live_stats.parquet
  local_kalshi/kalshi_orderbook.parquet
```

Rows are appended to JSONL as they arrive and compacted to Parquet every 10 s and at shutdown, so a crash loses at most a few seconds.

## League registry

`leagues.json` maps each league to its ESPN slug, Polymarket Gamma series id, Polymarket slug prefix and Kalshi series. The Big 5 European leagues (EPL, La Liga, Serie A, Bundesliga, Ligue 1), UCL, and the Europa League are enabled. Championship and MLS are listed but disabled. Enable one with `"enabled": true` or pass `--leagues laliga,seriea`.

## Commands (run from the repository root)

```bash
# Fixtures + resolved Polymarket/Kalshi ids for the next 7 days
python live_capture/recorder.py --leagues epl,ucl list --days 7

# Record one match for a fixed time (smoke test)
python live_capture/recorder.py --leagues epl record --espn-id 401879192 --duration 20

# Matchday daemon: starts each match 30 min before kickoff, stops ~3 min after ESPN full time
# (hard stop 3.5 h after kickoff). Exits when nothing is live or upcoming in the next 12 h.
python live_capture/recorder.py --leagues epl,ucl daemon --pre-minutes 30 --exit-when-idle
```

Default output is `live_capture/data/`. Override with `--out`. The league registry defaults to `live_capture/leagues.json` and can be replaced with `--registry`.

## Columns

- Polymarket: `feed_seen_utc, venue_ts_utc, feed_latency_ms, outcome, asset_id, event_type (book | price_change | last_trade_price | rest_snapshot), yes_bid, yes_bid_size, yes_ask, yes_ask_size, mid, spread, last_price, trade_price, trade_size, trade_side, depth_top5_json, ...`. The local book is rebuilt from `book` snapshots and `price_change` deltas. `venue_ts_utc` on the initial `book` snapshot is the time of the last book change, so its latency is the snapshot's age, not network delay.
- Kalshi: `feed_seen_utc, request_started_utc, request_latency_ms, outcome, market_ticker, yes_bid, yes_bid_size, yes_ask, yes_ask_size, depth_top5_json, depth_full_json, ...`. Kalshi only returns resting bids: YES bid = best YES bid, YES ask = 1 - best NO bid.
- ESPN: `feed_seen_utc, status_name, status_state, period, display_clock, clock_seconds, home_score, away_score, match_stats_available`, plus home_/away_ shots, shots_on_target, possession_pct, corners, fouls, yellow_cards, red_cards, saves, offsides, blocked_shots, passes, accurate_passes, penalty_kicks, and the latest key event. Before kickoff ESPN returns season stats, so the match stats stay null and `match_stats_available=false`.

## Tests

```bash
python -m pytest -q live_capture/tests
```

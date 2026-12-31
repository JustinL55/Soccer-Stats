# Track B: live soccer capture

Records, for each match, three streams stamped with our own UTC receive time (`feed_seen_utc`):

| Stream | Source | Cadence | Output |
|---|---|---|---|
| Polymarket order book + trades | public CLOB WebSocket `wss://ws-subscriptions-clob.polymarket.com/ws/market` (YES tokens for home/draw/away), plus a REST `/book` heartbeat | real time; heartbeat every 30 s | `public/polymarket_orderbook.parquet` |
| ESPN live state + box score | `site.api.espn.com/.../soccer/<league>/summary?event=<id>` | every 15 s | `public/espn_live_stats.parquet` |
| Kalshi order book | public REST `GET /markets/<ticker>/orderbook` (no key). Kalshi's WebSocket requires authentication (HTTP 401 without a token), so REST polling is used | every 1.5 s per market | `local_kalshi/kalshi_orderbook.parquet` |

`local_kalshi/` is kept separate because Kalshi's terms restrict redistribution. Do not upload it to the public Hugging Face dataset, do not commit it, and do not store it as a GitHub Actions artifact. `upload_hf.py` may copy Kalshi Parquet only to a private Hugging Face dataset after verifying `private=True`.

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
python live_capture/recorder.py --leagues epl,ucl daemon --pre-minutes 30 --exit-when-idle --run-for 19800 --drain-hours 3.5
```

Default output is `live_capture/data/`. Override with `--out`. The league registry defaults to `live_capture/leagues.json` and can be replaced with `--registry`.

## Columns

- Polymarket: `feed_seen_utc, venue_ts_utc, feed_latency_ms, outcome, asset_id, event_type (book | price_change | last_trade_price | rest_snapshot), yes_bid, yes_bid_size, yes_ask, yes_ask_size, mid, spread, last_price, trade_price, trade_size, trade_side, depth_top5_json, ...`. The local book is rebuilt from `book` snapshots and `price_change` deltas. `venue_ts_utc` on the initial `book` snapshot is the time of the last book change, so its latency is the snapshot's age, not network delay.
- Kalshi: `feed_seen_utc, request_started_utc, request_latency_ms, outcome, market_ticker, yes_bid, yes_bid_size, yes_ask, yes_ask_size, depth_top5_json, depth_full_json, ...`. Kalshi only returns resting bids: YES bid = best YES bid, YES ask = 1 - best NO bid.
- ESPN: `feed_seen_utc, status_name, status_state, period, display_clock, clock_seconds, home_score, away_score, match_stats_available`, plus home_/away_ shots, shots_on_target, possession_pct, corners, fouls, yellow_cards, red_cards, saves, offsides, blocked_shots, passes, accurate_passes, penalty_kicks, and the latest key event. Before kickoff ESPN returns season stats, so the match stats stay null and `match_stats_available=false`.

## Hugging Face upload

After a capture, compact and upload with `HF_TOKEN` set:

```bash
python live_capture/upload_hf.py
```

- Public files go to [`JustinL55/soccer-prediction-markets`](https://huggingface.co/datasets/JustinL55/soccer-prediction-markets) under `live_capture/<league>/<match_dir>/` as unique per-run names such as `manifest_<utc_ts>_<run_id>.json` and `public/polymarket_orderbook_<utc_ts>_<run_id>.parquet`.
- Kalshi files go only to `HF_KALSHI_PRIVATE_REPO` (default `JustinL55/soccer-prediction-markets-kalshi-private`) with the same non-overwriting names under `local_kalshi/`. The script calls `HfApi.repo_info` and uploads Kalshi data only when `private is True`. If the repo is missing, public, or the check fails, the Kalshi upload is refused.
- Each target repo receives at most one `create_commit` per run. `GITHUB_RUN_ID` is used as the run id when present.
- If `HF_TOKEN` is missing or empty, the script prints a message and exits 0.

## GitHub Actions

Two workflows run Track B in the cloud on GitHub-hosted Ubuntu runners.

**Matchday capture** ([`.github/workflows/live-capture.yml`](../.github/workflows/live-capture.yml)) runs on a UTC schedule (`10:17`, `13:17`, `16:17`, `19:17`, `22:17`) and on `workflow_dispatch`. Each scheduled job starts `recorder.py daemon --exit-when-idle` with a 3.5 hour lookahead and a 5.5 hour runtime cap so the job stays under GitHub's 6 hour limit. When `--run-for` is set, the daemon stops starting new matches once remaining runtime is below `--drain-hours` (default `--max-match-hours`) and then lets already-active matches finish. Non-matchdays exit in seconds. After capture, Parquet is compacted and `upload_hf.py` runs with `if: always()`. `local_kalshi/` is never uploaded as a GitHub Actions artifact.

GitHub auto-disables scheduled workflows after 60 days without repository commits, which can happen during the summer off-season. Push a commit or re-enable the workflow in the Actions tab before the next matchday window if the schedule has gone quiet.

**PR smoke test** ([`.github/workflows/live-capture-test.yml`](../.github/workflows/live-capture-test.yml)) runs on pull requests that touch `live_capture/**` or `.github/workflows/**`. It runs `pytest live_capture/tests`, then `recorder.py list --days 3`. If an enabled-league match is live or kicks off within 48 hours, it records one ESPN id for about 25 seconds (no upload) and prints Polymarket, Kalshi, and ESPN row counts so runner connectivity is visible in the check logs.

### Repository secret

Uploads from the matchday workflow need a Hugging Face token with write access to both datasets:

1. Open the GitHub repository **Settings → Secrets and variables → Actions**.
2. Add a repository secret named `HF_TOKEN` with a Hugging Face write token.
3. Optional: add a repository variable `HF_KALSHI_PRIVATE_REPO` to override the default private Kalshi dataset id.

The private Kalshi dataset must already exist and be private. The upload script will not create it and will not upload Kalshi files unless the Hub reports `private=True`.

Manual dispatch inputs: `mode` (`daemon` or `smoke_test`), `duration_seconds`, `leagues`, and `upload`.

## Tests

```bash
python -m pytest -q live_capture/tests
```

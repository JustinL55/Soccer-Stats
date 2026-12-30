# Soccer prediction-market dataset

[![Hugging Face Dataset](https://img.shields.io/badge/Hugging%20Face-soccer--prediction--markets-FFD21E?logo=huggingface&logoColor=black)](https://huggingface.co/datasets/JustinL55/soccer-prediction-markets)
[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Parquet](https://img.shields.io/badge/Format-Parquet-50ABF1)](https://parquet.apache.org/)
[![v0.2](https://img.shields.io/badge/Release-v0.2-2EA44F)](https://huggingface.co/datasets/JustinL55/soccer-prediction-markets)

This repository builds a synchronized research dataset that joins soccer match events with prediction-market trade, price, and live order-book timelines across ESPN, Polymarket, and Kalshi. The public tables, pipeline, and GitHub Actions capture loop are designed to run at **$0**.

> **Headline finding.** All **278/278** completed 2026/27 Premier League and Champions League matches matched on ESPN, Polymarket, and Kalshi. The public release has **738,004** Polymarket observations (**738K+**); adding **6,323,252** local Kalshi trades brings the research tape to **7.06M+** market observations. On **600** paired goals, **Kalshi repriced first on 98.5%** of events, with a **3.42 s median lead** over Polymarket.

![Dataset preview: AEK Athens 2–3 Real Madrid (UCL, 4 Nov 2026). Full-match Polymarket and Kalshi home-win prices, a zoomed 78' goal reaction window, and sample joined-timeline rows.](docs/dataset_preview.png)

*Preview: AEK Athens 2–3 Real Madrid (UCL, 4 November 2026). Home-win implied probability from synchronized ESPN play-by-play, Polymarket trades, and Kalshi trades, including the 78' goal zoom and sample `joined_timeline` rows.*

## Quickstart (about 10 seconds)

Load the public v0.2 tables from Hugging Face without cloning the pipeline. `pandas`, `duckdb`, and `huggingface_hub` are already in [`requirements.txt`](requirements.txt).

```python
import duckdb

# Public v0.2 Parquet on Hugging Face. revision="v0.2" pins the enriched release.
duckdb.sql("""
    SELECT competition, home_team, away_team, kickoff_utc
    FROM 'hf://datasets/JustinL55/soccer-prediction-markets@v0.2/data/matches.parquet'
    LIMIT 5
""").show()
```

```python
from datasets import load_dataset

matches = load_dataset(
    "JustinL55/soccer-prediction-markets",
    data_files="data/matches.parquet",
    revision="v0.2",
    split="train",
)
print(matches[0])
```

`datasets` is optional (`pip install datasets`). Kalshi trades and candles are **not** in the public Hugging Face repo; fetch them locally with `scripts/fetch_kalshi.py` (see [Public tables and local Kalshi data](#public-tables-and-local-kalshi-data)).

## What you can study with this

- **Event-driven market microstructure.** Align goals, red cards, and VAR mentions from ESPN with Polymarket trades and sampled prices in `event_windows_public.parquet` and `joined_timeline_public.parquet`.
- **Cross-venue price discovery and latency.** Compare Polymarket vs Kalshi reaction times around the same ESPN wallclock; the v0.1 lag study is in [Cross-venue reaction lag](#cross-venue-reaction-lag).
- **Causal in-play win-probability modeling.** v0.2 `joined_timeline_public.parquet` adds zero-lookahead running state (score, cards, substitutions, elapsed time, period, stoppage) computed only from ESPN events timestamped at or before each market observation.
- **Live order-book liquidity dynamics (Track B).** Record Polymarket CLOB books and trades, Kalshi REST books, and ESPN live box scores with local UTC receive timestamps for the Big 5, UCL, and Europa League.

## Scope

v0.1 covers completed **2026/27 Premier League** and **UEFA Champions League** matches through 27 December 2026 (UTC). v0.2 keeps those 278 matches and adds ESPN box scores, lineups, and causal in-play running state. Track B records live Polymarket and Kalshi order books with ESPN live stats for the Big 5 European leagues plus UCL and the Europa League.

Each fixture is matched across three public sources:

- **ESPN** scoreboards and match summaries (kickoff, score, timestamped key events)
- **Polymarket** moneyline markets (trades and sampled prices)
- **Kalshi** game-winner markets (canonical event and market tickers)

The observation window for every match runs from 15 minutes before scheduled kickoff to 3 hours after kickoff. Polymarket NO trades are stored as YES-equivalent prices (`1 − price`). Missing values stay null.

## Verified v0.1 results

These figures come from [`dataset_v0_1/validation_report.json`](dataset_v0_1/validation_report.json), generated on 28 December 2026 after a full local build.

| Quantity | Value |
| --- | ---: |
| Matches matched on ESPN, Polymarket, and Kalshi | **278 / 278** |
| Premier League matches | 170 |
| Champions League matches | 108 |
| ESPN match events | **7,545** |
| Polymarket observations | **738,004** |
| Polymarket trades | 719,601 |
| Polymarket price points | 18,403 |
| Local Kalshi trades | **6,323,252** |
| Local Kalshi 1-minute candles | 112,474 |
| Public joined-timeline rows | 738,004 |
| Public event-window rows | 2,772 |

All 278 completed fixtures matched on every venue. Score reconciliation against ESPN finals passed for every match, including 31 own goals. Settlement on both venues agreed with the ESPN result for all 834 contracts.

### Cross-venue reaction lag

Reaction time is the first trade that crosses halfway from the pre-event baseline (median price in `[-180s, -45s]`) to the post-event level (median price in `[+30s, +150s]`), searched in `[-45s, +180s]` around the ESPN wallclock. The measured contract is the affected team's win market, or the opponent's win market for a red card. A paired event requires `|move| ≥ 0.08` on both venues. Positive lead means Kalshi crossed first.

| Sample | Paired events | Median Kalshi lead | Kalshi first |
| --- | ---: | ---: | ---: |
| Goals | **600** | **3.42 s** | **98.5%** |
| Red cards | 20 | 2.34 s | 90.0% |
| Premier League goals | 342 | 3.38 s | 98.8% |
| Champions League goals | 258 | 3.46 s | 98.1% |

On the 600 paired goals, Kalshi led Polymarket by a median **3.42 seconds**, and Kalshi moved first on **98.5%** of those goals. Polymarket trade timestamps are whole seconds (block timestamps). Kalshi timestamps have microsecond precision. ESPN wallclock is a provider timestamp, so reaction-minus-ESPN values describe feed timing. Markets often move several seconds before the ESPN wallclock.

## Public tables and local Kalshi data

The public research tables and the Kalshi half of the dataset are kept separate.

**Public tables** include:

- `matches.parquet` — fixture metadata plus the canonical Kalshi ticker crosswalk
- `contracts.parquet` — home / draw / away contract identifiers for both venues
- `match_events.parquet` — ESPN key events with reconstructed scores
- `polymarket_observations.parquet` — Polymarket trades and price points
- `joined_timeline_public.parquet` — Polymarket observations joined backward to the latest ESPN event
- `event_windows_public.parquet` — Polymarket trade windows around goals, red cards, and VAR mentions

These public Parquet tables are released on Hugging Face as [`JustinL55/soccer-prediction-markets`](https://huggingface.co/datasets/JustinL55/soccer-prediction-markets). This GitHub repository stores the pipeline, source notes, and the v0.1 validation report. Large Parquet files stay out of git.

**Kalshi trades and candles** are generated locally. Kalshi's Developer Agreement restricts redistributing Kalshi API data, so `scripts/fetch_kalshi.py` lets any researcher pull that half from Kalshi's public API using the ticker crosswalk in `matches.parquet`. Local output lands in `dataset_v0_1/local_kalshi/` and includes Kalshi observations, a joined timeline with both venues, Kalshi event windows, and `cross_venue_lag.parquet`. Never commit `local_kalshi/`, never upload it as a GitHub Actions artifact on this public repo, and never upload it to the public Hugging Face dataset.

Review the upstream terms in [`docs/`](docs/) before collecting or sharing data, including [`docs/kalshi-dev.pdf`](docs/kalshi-dev.pdf) and [`docs/poly-tos.html`](docs/poly-tos.html).

## v0.2 historical enrichment

v0.2 is published on Hugging Face as [`JustinL55/soccer-prediction-markets`](https://huggingface.co/datasets/JustinL55/soccer-prediction-markets), tagged `v0.2`. The public release has **8 Parquet tables**:

- `matches.parquet`
- `contracts.parquet`
- `match_events.parquet`
- `polymarket_observations.parquet`
- `event_windows_public.parquet`
- `match_stats.parquet` — final ESPN box-score statistics for both teams in every match
- `lineups.parquet` — starting lineups and listed substitutes
- `joined_timeline_public.parquet` — every v0.1 column and row, plus causal running-state features computed only from ESPN events timestamped at or before each market observation (score, cards, substitutions, elapsed time, period, stoppage)

The v0.2 validator runs **32/32** checks, including coverage of all 278 matches, unchanged original timeline columns, and zero lookahead. Load a table with `revision="v0.2"`.

The enrichment pipeline lives in [`v0_2/`](v0_2/). Paths default to the repository root and can be overridden with CLI flags:

```bash
python v0_2/run_all.py
python v0_2/fetch_espn.py --refresh
python v0_2/build_stats.py --matches dataset_v0_1/public/matches.parquet --out dataset_v0_2
python v0_2/build_timelines.py --src dataset_v0_1 --out dataset_v0_2
python v0_2/validate_v0_2.py --v1 dataset_v0_1 --v2 dataset_v0_2
```

`v0_2/espn_cache/` and `dataset_v0_2/` are gitignored. Kalshi-inclusive v0.2 timelines stay under `dataset_v0_2/local_kalshi/`.

## Track B live capture

[`live_capture/recorder.py`](live_capture/recorder.py) records three streams per match, each stamped with local UTC receive time:

- Polymarket CLOB WebSocket order book and trades, with a REST `/book` heartbeat
- Kalshi public REST order-book snapshots (the Kalshi WebSocket requires authentication)
- ESPN live summary and box-score stats every 15 seconds

Enabled leagues in [`live_capture/leagues.json`](live_capture/leagues.json) are the Big 5 European leagues plus UCL and the Europa League: `epl`, `laliga`, `seriea`, `bundesliga`, `ligue1`, `ucl`, `europa`. Championship and MLS are listed and disabled.

```bash
python live_capture/recorder.py --leagues epl,ucl list --days 7
python live_capture/recorder.py --leagues epl record --espn-id 401879192 --duration 20
python live_capture/recorder.py --leagues epl,ucl,laliga,seriea,bundesliga,ligue1,europa daemon --pre-minutes 30 --exit-when-idle
```

Public capture files land under `live_capture/data/<league>/.../public/`. Kalshi order books land under `local_kalshi/` and stay off the public Hugging Face dataset; `live_capture/upload_hf.py` uploads them only to a private Kalshi dataset after verifying the repo is private (`private is True`, fail closed). GitHub Actions can run the matchday daemon ([`.github/workflows/live-capture.yml`](.github/workflows/live-capture.yml), UTC `10:17`, `13:17`, `16:17`, `19:17`, `22:17`) and a PR connectivity smoke test ([`.github/workflows/live-capture-test.yml`](.github/workflows/live-capture-test.yml)). Uploads need the `HF_TOKEN` repository secret. See [`live_capture/README.md`](live_capture/README.md) for columns, layout, drain behavior, unique per-run Hugging Face paths, and the `HF_TOKEN` secret. GitHub auto-disables scheduled workflows after 60 days without repository commits.

## Repository layout

```
pipeline/                 earlier ESPN / fixture-matching probes
scripts/build_historical.py
scripts/fetch_kalshi.py
scripts/validate_dataset.py
scripts/sm_http.py        shared HTTP, cache, and rate-limit helpers
scripts/common.py         cached GET helper used by the original probe
v0_2/                     ESPN box scores, lineups, causal timelines, 32-check validator
live_capture/             Track B live recorder, Hugging Face upload, league registry, and unit tests
docs/                     Polymarket and Kalshi API notes, terms, and dataset_preview.png
dataset_v0_1/validation_report.json
tests/                    import, CLI, and validation checks
.github/workflows/        Track B matchday capture and PR live connectivity smoke test
```

Runtime directories created by the pipeline (`cache/`, `logs/`, `dataset_v0_1/public/`, `dataset_v0_1/local_kalshi/`, `dataset_v0_2/`, `v0_2/espn_cache/`, `live_capture/data/`, `live_capture/smoke_test/`, and any `local_kalshi/` folder) are gitignored.

## Setup

Python 3.12 or newer is recommended.

```bash
git clone https://github.com/JustinL55/Soccer-Stats.git
cd Soccer-Stats
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## CLI usage

Build the public 2026/27 tables from ESPN and Polymarket. Stages are resumable and reuse cached HTTP responses:

```bash
python scripts/build_historical.py
python scripts/build_historical.py --poly-months 2026-12
python scripts/build_historical.py --stages build,validate
python scripts/build_historical.py --refresh-discovery --workers 4
```

Available stages: `discover`, `match`, `events`, `poly`, `build`, `validate`.

After `matches.parquet` is available (from a local build or from the Hugging Face public tables), fetch Kalshi observations locally:

```bash
python scripts/fetch_kalshi.py \
    --matches dataset_v0_1/public/matches.parquet \
    --out dataset_v0_1/local_kalshi/
```

Optional filters:

```bash
python scripts/fetch_kalshi.py \
    --matches dataset_v0_1/public/matches.parquet \
    --out dataset_v0_1/local_kalshi/ \
    --months 2026-12 \
    --competitions epl,ucl \
    --limit 10 \
    --workers 3
```

Validate a local dataset directory and refresh the report:

```bash
python scripts/validate_dataset.py
python scripts/validate_dataset.py --dataset-dir dataset_v0_1
```

Show CLI help:

```bash
python scripts/build_historical.py --help
python scripts/fetch_kalshi.py --help
python scripts/validate_dataset.py --help
python v0_2/run_all.py --help
python live_capture/recorder.py --help
```

## Tests

```bash
python -m pytest
```

The suite checks module imports, CLI `--help` and argument parsing, the committed validation report, schema helpers used by the validator, v0.2 path defaults, and the Track B live-capture unit tests (recorder plus Hugging Face upload compliance).

## Data notes

- ESPN event order is preserved in `event_seq`. A few wallclock values are 1–3 seconds out of order near period ends.
- ESPN attributes an own-goal team to the benefiting side; `score_after` uses that team.
- Polymarket price-history retention is tiered by age: about 1-minute samples for the last week, 5-minute samples back to late October 2026, 1-hour samples back to early October 2026, and none before that. Trades are available for every matched match.
- The public joined timeline is a backward as-of join on ESPN wallclock. ESPN wallclock is a provider timestamp, so this table aligns market observations to the latest provider event for research use.
- Kalshi candlesticks are indexed by the end of each period.
- 2025/26 matching coverage is recorded in the validation report for reference. The v0.1 event and market tables cover completed 2026/27 matches.

# Soccer prediction-market dataset pipeline

This repository builds a synchronized research dataset that joins soccer match events with prediction-market trade and price timelines. v0.1 covers completed **2026/27 Premier League** and **UEFA Champions League** matches through 27 December 2026 (UTC).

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

**Kalshi trades and candles** are generated locally. Kalshi's Developer Agreement restricts redistributing Kalshi API data, so `scripts/fetch_kalshi.py` lets any researcher pull that half from Kalshi's public API using the ticker crosswalk in `matches.parquet`. Local output lands in `dataset_v0_1/local_kalshi/` and includes Kalshi observations, a joined timeline with both venues, Kalshi event windows, and `cross_venue_lag.parquet`.

Review the upstream terms in [`docs/`](docs/) before collecting or sharing data, including [`docs/kalshi-dev.pdf`](docs/kalshi-dev.pdf) and [`docs/poly-tos.html`](docs/poly-tos.html).

## Repository layout

```
pipeline/                 earlier ESPN / fixture-matching probes
scripts/build_historical.py
scripts/fetch_kalshi.py
scripts/validate_dataset.py
scripts/sm_http.py        shared HTTP, cache, and rate-limit helpers
scripts/common.py         cached GET helper used by the original probe
docs/                     Polymarket and Kalshi API notes and terms
dataset_v0_1/validation_report.json
tests/                    import, CLI, and validation checks
```

Runtime directories created by the pipeline (`cache/`, `logs/`, `dataset_v0_1/public/`, `dataset_v0_1/local_kalshi/`) are gitignored.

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
```

## Tests

```bash
python -m pytest tests
```

The suite checks module imports, CLI `--help` and argument parsing, the committed validation report, and schema helpers used by the validator.

## Data notes

- ESPN event order is preserved in `event_seq`. A few wallclock values are 1–3 seconds out of order near period ends.
- ESPN attributes an own-goal team to the benefiting side; `score_after` uses that team.
- Polymarket price-history retention is tiered by age: about 1-minute samples for the last week, 5-minute samples back to late October 2026, 1-hour samples back to early October 2026, and none before that. Trades are available for every matched match.
- The public joined timeline is a backward as-of join on ESPN wallclock. ESPN wallclock is a provider timestamp, so this table aligns market observations to the latest provider event for research use.
- Kalshi candlesticks are indexed by the end of each period.
- 2025/26 matching coverage is recorded in the validation report for reference. The v0.1 event and market tables cover completed 2026/27 matches.

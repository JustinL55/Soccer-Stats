# ETL Package Layout

- `common/`: runtime config + database connection helpers
- `extract/`: source clients and request orchestration
- `load_raw/`: insert immutable API responses with payload hash dedupe
- `transform_core/`: normalized upserts into core schema
- `build_marts/`: incremental mart materialization logic
- `reconcile.py`: cross-provider entity and match identity matching helpers
- `run_pipeline.py`: starter end-to-end pipeline for football-data (extract -> raw -> core)

## Idempotent Flow
1. Extract by date window (`today-7` to `today+2`) with retries/backoff.
2. Load every response into `raw.api_responses` (dedupe by payload hash + source + endpoint).
3. Transform to CORE with upserts keyed by canonical IDs + source ID map.
4. Build MART incrementally by affected match IDs/seasons.
5. Re-fetch finished matches in a rolling revision window (default 14 days).

## Run
```bash
cp .env.example .env
export $(grep -v '^#' .env | xargs)
make init-db
make seed-stats
make run-pipeline
```

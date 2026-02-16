# Late-Arriving / Revised Data Strategy

## Why
Match stats and advanced metrics can be revised after final whistle. xG especially may be recomputed.

## Revision window policy
- Re-fetch all matches with `status = FINISHED` for last `N` days (default `N=14`, configurable `REVISION_WINDOW_DAYS`).
- Re-fetch also all matches with `status in (SCHEDULED, IN_PLAY)` for near-term operational freshness.

## Storage behavior
- RAW: always append new payload rows; dedupe exact same payload with `payload_hash`.
- CORE: upsert latest value by `(match_id, team_id, stat_code, source_system)` and set:
  - `as_of_fetched_at`
  - `source_last_updated_at` (if provided)
- Optional history table (`core.match_team_stats_history`) captures value changes over time.

## Observability
Track and alert on:
- count of updated stats by day/source
- matches with >1 revision after finished status
- source lag (`now - source_last_updated_at`)

## Consumer semantics
- MART tables represent latest-known truth.
- If historical-as-known-at-time is needed, query history tables by `as_of_fetched_at` snapshots.

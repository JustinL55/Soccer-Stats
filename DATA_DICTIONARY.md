# Data Dictionary

## `core.match_team_stats` canonical stat codes

| stat_code | Description | Unit | Expected Range | Notes |
|---|---|---|---|---|
| possession_pct | Team possession share in match | pct | 0-100 | Ideally both teams sum near 100 |
| shots_total | Total shots attempted | count | 0-60 | Includes blocked/off target unless provider differs |
| shots_on_target | Shots on target | count | 0-25 | Must be <= shots_total |
| corners | Corner kicks won | count | 0-25 | |
| fouls | Fouls committed | count | 0-40 | |
| offsides | Offside infractions | count | 0-15 | |
| yellow_cards | Yellow cards received | count | 0-10 | |
| red_cards | Red cards received | count | 0-4 | |
| xg | Expected goals created | goals | 0-8 | Source model dependent |
| xga | Expected goals conceded | goals | 0-8 | Often derived from opponent xg |
| xgot | Expected goals on target | goals | 0-8 | Optional, provider dependent |
| npxg | Non-penalty expected goals | goals | 0-8 | Optional |
| passes_completed | Completed passes | count | 0-1200 | Optional extension |
| passes_attempted | Attempted passes | count | 0-1400 | Optional extension |

## Core table definitions

### `raw.api_responses`
Immutable landing table for source payloads.
- `source_system`: upstream identifier (FOOTBALL_DATA, SPORTMONKS_XG, UNDERSTAT)
- `endpoint`: endpoint path/category
- `request_params`: JSON request payload/query params
- `fetched_at`: extraction timestamp
- `http_status`: HTTP status code
- `payload`: full JSON payload
- `payload_hash`: dedupe fingerprint

### `core.competitions`
Canonical competition dimension.
- `competition_id` (UUID, PK)
- `name`, `country`, `type`

### `core.seasons`
Canonical season dimension.
- `season_id` (UUID, PK)
- `competition_id` (FK)
- `season_name`, `start_date`, `end_date`

### `core.teams`
Canonical team dimension.
- `team_id` (UUID, PK)
- `name`, `short_name`, `country`

### `core.matches`
Canonical match fact/dimension hybrid.
- IDs: `match_id`, `competition_id`, `season_id`, teams
- metadata: kickoff/stage/status/venue
- scoreline fields: HT/FT/ET/pens flags and values
- audit timestamps

### `core.match_events`
Timeline event grain: one row per event.
- key: `match_event_id`
- timing: `minute`, optional `second`
- attribution: `team_id`, optional `player_id`
- type: `event_type` (GOAL/YC/RC/SUB)
- provider trace columns

### `core.source_id_map`
Cross-provider identity mapping table.
- PK: (`source_system`, `entity_type`, `external_id`)
- maps to canonical `internal_id`
- tracking: `first_seen_at`, `last_seen_at`

### `core.match_aliases`
Cross-provider match-level mapping and confidence.
- unique external mapping per source
- stores fingerprint and confidence score

### `mart.fact_match_team`
One row per `(match_id, team_id)` with wide canonical metrics for serving APIs/dashboards.

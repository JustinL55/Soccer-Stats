# Data Sources & Field Coverage

## Provider Strategy
- **Provider A (competition truth):** `FOOTBALL_DATA`
  - fixtures, results, teams, competitions, seasons
  - match status, scoreline, stage
  - box score stats via add-on (possession, shots, cards, etc.)
- **Provider B (advanced metrics):** `SPORTMONKS_XG` (primary) or `UNDERSTAT` (fallback by league)
  - xG/xGA and optional xGOT, npxG depending on plan/coverage

The schema stores `source_system`, `xg_provider`, and optional `definition_version` so provider swaps do not break downstream models.

---

## Field-to-Provider Mapping

| Domain | Field | Canonical Column | Primary Source | Secondary/Fallback | Notes |
|---|---|---|---|---|---|
| Competition | Competition name/code | `core.competitions.*` | FOOTBALL_DATA | SPORTMONKS_XG | Canonicalized in CORE |
| Season | Season label/date range | `core.seasons.*` | FOOTBALL_DATA | SPORTMONKS_XG | Source dates normalized |
| Team | Team identity/name | `core.teams.*` | FOOTBALL_DATA | SPORTMONKS_XG | Alias table handles naming drift |
| Match | Kickoff UTC | `core.matches.kickoff_utc` | FOOTBALL_DATA | SPORTMONKS_XG | Reconciliation key component |
| Match | Stage | `core.matches.stage` | FOOTBALL_DATA | SPORTMONKS_XG | League/UCL stage mapping |
| Match | Venue | `core.matches.venue` | FOOTBALL_DATA | SPORTMONKS_XG | Nullable |
| Match | Status | `core.matches.status` | FOOTBALL_DATA | SPORTMONKS_XG | SCHEDULED/IN_PLAY/FINISHED |
| Scoreline | HT/FT goals | `core.matches.*goals` | FOOTBALL_DATA | SPORTMONKS_XG | Provider precedence defined in MART |
| Scoreline | ET/Pens flags/results | `core.matches.went_*`, `*_penalty_goals` | FOOTBALL_DATA | SPORTMONKS_XG | Nullable when unavailable |
| Events | Goals/cards/subs timeline | `core.match_events.*` | FOOTBALL_DATA | SPORTMONKS_XG | `event_type` canonicalized |
| Box stats | possession_pct | `core.match_team_stats` (`stat_code=possession_pct`) | FOOTBALL_DATA | SPORTMONKS_XG | Unit: pct |
| Box stats | shots_total, shots_on_target | `core.match_team_stats` | FOOTBALL_DATA | SPORTMONKS_XG | Unit: count |
| Box stats | corners, fouls, offsides | `core.match_team_stats` | FOOTBALL_DATA | SPORTMONKS_XG | Unit: count |
| Box stats | yellow_cards, red_cards | `core.match_team_stats` | FOOTBALL_DATA | SPORTMONKS_XG | Unit: count |
| xG | xg | `core.match_team_stats` (`stat_code=xg`) | SPORTMONKS_XG | UNDERSTAT | Unit: goals |
| xG | xga (derived) | `core.match_team_stats` (`stat_code=xga`) | DERIVED | N/A | Opponent xG derivation if missing |
| xG | xgot | `core.match_team_stats` (`stat_code=xgot`) | SPORTMONKS_XG | none | Optional |
| xG | npxg | `core.match_team_stats` (`stat_code=npxg`) | SPORTMONKS_XG/UNDERSTAT | none | Optional |

---

## Precedence Rules in MART
1. Use `core.stat_definitions.preferred_source_system` when configured.
2. Else use source priority by stat family:
   - box stats: `FOOTBALL_DATA` then `SPORTMONKS_XG`
   - xG stats: `SPORTMONKS_XG` then `UNDERSTAT`
3. If no source has value, emit `NULL` and flag missingness in quality checks.

---

## Provenance Requirements
Every stat row in `core.match_team_stats` must include:
- `source_system`
- `provider_stat_key` (raw key/name)
- `as_of_fetched_at`
- `definition_version` (when provider exposes model/version)

This allows retroactive recomputation and source-aware QA.

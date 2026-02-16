# Soccer Stats Database Specification (North Star)

## 1) Product Goal
Build a configurable historical + incremental soccer data warehouse that answers match-level questions for:
- Big 5 leagues: EPL, La Liga, Bundesliga, Serie A, Ligue 1
- UEFA Champions League
- Backfill window: default **last 5 seasons**, configurable via `BACKFILL_SEASONS`.

Primary output is a match page equivalent to common search-engine match summaries, plus analytics-ready tables.

---

## 2) Questions the Database Must Answer

### Match page (per match)
1. What competition, season, stage, kickoff UTC, and venue does this match belong to?
2. Who were the home/away teams, managers, and formations (if available)?
3. What was the scoreline (HT, FT, ET, penalties flags/results)?
4. What team-level match stats were recorded?
   - possession %
   - shots total / on target
   - corners, fouls, offsides
   - yellow/red cards
   - xG, xGA
   - optional: xGOT, npxG
5. What timeline events occurred (goals, cards, substitutions), and when?

### Cross-match / analytics
6. Team form: what are average xG/xGA and shots over last N matches?
7. Competition trends: which teams overperform/underperform xG by season?
8. Data quality: which matches are missing key stats by source/provider?
9. Provider comparison: where do stat values differ between providers?

---

## 3) Scope

### In scope (v1)
- Competitions: Big 5 + UCL
- Seasons: configurable rolling window (default 5)
- Entities: competitions, seasons, teams, matches, match events, match team stats, source ID mappings
- Layered storage: RAW -> CORE -> MART
- Idempotent ETL with revision window re-fetch

### Optional in v1
- Players and manager dimensions
- Detailed shot/event coordinates
- Full standings history snapshots

---

## 4) Required Field Definitions

### Match metadata
- `competition`: canonical competition record (e.g., EPL)
- `season`: canonical season record (e.g., 2024/25)
- `stage`: league matchday, UCL group/knockout phase, etc.
- `kickoff_utc`: timestamp normalized to UTC
- `venue`: stadium text field (nullable)

### Teams
- `home_team_id`, `away_team_id`: canonical team IDs
- `home_manager_name`, `away_manager_name`: optional text
- `home_formation`, `away_formation`: optional text (e.g., 4-3-3)

### Scoreline
- `home_goals`, `away_goals`: final regulation/ET goals per provider convention
- `ht_home_goals`, `ht_away_goals`: halftime score
- `went_extra_time`: bool
- `went_penalties`: bool
- `home_penalty_goals`, `away_penalty_goals`: nullable integers

### Team match stats (canonical `stat_code` format)
- numeric or text values with explicit unit
- source-aware and provider-version-aware
- can store multiple providers for same stat in CORE

### Timeline events
- event types: `GOAL`, `YELLOW_CARD`, `RED_CARD`, `SUBSTITUTION`
- `minute` required, `second` optional
- optional player linkage in v1

---

## 5) Non-functional Requirements
- **Idempotency**: re-running ETL must not duplicate data.
- **Auditability**: every transform must be reproducible from immutable RAW payloads.
- **Provider portability**: xG provider can be replaced without schema rewrite.
- **Freshness**: near-daily updates, plus rolling revision window for late changes.
- **Data quality**: completeness checks for required match-page fields.

---

## 6) Example Queries (North-Star Acceptance)

```sql
-- Q1: Full match page payload for one match
select
  m.match_id,
  c.name as competition,
  s.season_name,
  m.stage,
  m.kickoff_utc,
  m.venue,
  ht.name as home_team,
  at.name as away_team,
  m.ht_home_goals,
  m.ht_away_goals,
  m.home_goals,
  m.away_goals,
  m.went_extra_time,
  m.went_penalties
from core.matches m
join core.competitions c on c.competition_id = m.competition_id
join core.seasons s on s.season_id = m.season_id
join core.teams ht on ht.team_id = m.home_team_id
join core.teams at on at.team_id = m.away_team_id
where m.match_id = :match_id;
```

```sql
-- Q2: Team-level canonical stats for a match (provider precedence already applied in mart)
select
  team_id,
  possession_pct,
  shots_total,
  shots_on_target,
  corners,
  fouls,
  offsides,
  yellow_cards,
  red_cards,
  xg,
  xga,
  xgot,
  npxg
from mart.fact_match_team
where match_id = :match_id;
```

```sql
-- Q3: Timeline events ordered like a live ticker
select minute, second, event_type, team_id, player_name, detail
from mart.fact_match_events
where match_id = :match_id
order by minute, coalesce(second, 0), event_sequence;
```

```sql
-- Q4: Last 10 finished matches for a team with xG trend
select
  m.kickoff_utc,
  f.xg,
  f.xga,
  f.goals_for,
  f.goals_against
from mart.fact_match_team f
join core.matches m on m.match_id = f.match_id
where f.team_id = :team_id and m.status = 'FINISHED'
order by m.kickoff_utc desc
limit 10;
```

```sql
-- Q5: Completeness monitor for required match-page stats
select
  season_id,
  competition_id,
  count(*) as team_match_rows,
  avg(case when possession_pct is not null then 1 else 0 end) as possession_fill_rate,
  avg(case when xg is not null then 1 else 0 end) as xg_fill_rate
from mart.fact_match_team
group by 1,2;
```

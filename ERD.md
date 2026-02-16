# ERD (RAW -> CORE -> MART)

```mermaid
erDiagram
  RAW_API_RESPONSES {
    bigint raw_response_id PK
    text source_system
    text endpoint
    jsonb request_params
    timestamptz fetched_at
    int http_status
    jsonb payload
    text payload_hash
  }

  CORE_COMPETITIONS {
    uuid competition_id PK
    text name
    text country
    text type
    timestamptz created_at
    timestamptz updated_at
  }

  CORE_SEASONS {
    uuid season_id PK
    uuid competition_id FK
    text season_name
    date start_date
    date end_date
  }

  CORE_TEAMS {
    uuid team_id PK
    text name
    text short_name
    text country
  }

  CORE_MATCHES {
    uuid match_id PK
    uuid competition_id FK
    uuid season_id FK
    timestamptz kickoff_utc
    text stage
    text status
    uuid home_team_id FK
    uuid away_team_id FK
    int home_goals
    int away_goals
    int ht_home_goals
    int ht_away_goals
    bool went_extra_time
    bool went_penalties
  }

  CORE_MATCH_EVENTS {
    uuid match_event_id PK
    uuid match_id FK
    smallint minute
    smallint second
    uuid team_id FK
    text event_type
    uuid player_id
    text provider_event_id
  }

  CORE_MATCH_TEAM_STATS {
    uuid match_id FK
    uuid team_id FK
    text stat_code FK
    numeric value_numeric
    text value_text
    text unit
    text source_system
    bool is_official
    bool is_derived
  }

  CORE_STAT_DEFINITIONS {
    text stat_code PK
    text description
    text unit
    numeric expected_range_min
    numeric expected_range_max
    text preferred_source_system
  }

  CORE_SOURCE_ID_MAP {
    text source_system
    text entity_type
    text external_id
    uuid internal_id
    timestamptz first_seen_at
    timestamptz last_seen_at
  }

  CORE_MATCH_ALIASES {
    uuid match_id
    text source_system
    text external_match_id
    numeric confidence
    text match_key_fingerprint
  }

  MART_FACT_MATCH_TEAM {
    uuid match_id
    uuid team_id
    numeric possession_pct
    int shots_total
    int shots_on_target
    int corners
    int fouls
    int offsides
    int yellow_cards
    int red_cards
    numeric xg
    numeric xga
    numeric xgot
    numeric npxg
  }

  CORE_COMPETITIONS ||--o{ CORE_SEASONS : has
  CORE_COMPETITIONS ||--o{ CORE_MATCHES : contains
  CORE_SEASONS ||--o{ CORE_MATCHES : contains
  CORE_TEAMS ||--o{ CORE_MATCHES : home_team
  CORE_TEAMS ||--o{ CORE_MATCHES : away_team
  CORE_MATCHES ||--o{ CORE_MATCH_EVENTS : has
  CORE_TEAMS ||--o{ CORE_MATCH_EVENTS : attributed_to
  CORE_MATCHES ||--o{ CORE_MATCH_TEAM_STATS : has
  CORE_TEAMS ||--o{ CORE_MATCH_TEAM_STATS : has
  CORE_STAT_DEFINITIONS ||--o{ CORE_MATCH_TEAM_STATS : defines
  CORE_MATCHES ||--o{ CORE_MATCH_ALIASES : maps
```

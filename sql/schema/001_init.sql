create schema if not exists raw;
create schema if not exists core;
create schema if not exists mart;

create table if not exists raw.api_responses (
  raw_response_id bigserial primary key,
  source_system text not null,
  endpoint text not null,
  request_params jsonb not null,
  fetched_at timestamptz not null,
  http_status int not null,
  payload jsonb not null,
  payload_hash text not null,
  unique (source_system, endpoint, payload_hash)
);

create table if not exists core.competitions (
  competition_id uuid primary key,
  name text not null,
  country text,
  type text not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists core.seasons (
  season_id uuid primary key,
  competition_id uuid not null references core.competitions(competition_id),
  season_name text,
  start_date date,
  end_date date
);

create table if not exists core.teams (
  team_id uuid primary key,
  name text not null,
  short_name text,
  country text
);

create table if not exists core.matches (
  match_id uuid primary key,
  competition_id uuid references core.competitions(competition_id),
  season_id uuid references core.seasons(season_id),
  kickoff_utc timestamptz,
  stage text,
  status text,
  home_team_id uuid references core.teams(team_id),
  away_team_id uuid references core.teams(team_id),
  home_goals int,
  away_goals int,
  ht_home_goals int,
  ht_away_goals int,
  went_extra_time bool,
  went_penalties bool,
  home_penalty_goals int,
  away_penalty_goals int,
  venue text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists core.match_events (
  match_event_id uuid primary key,
  match_id uuid not null references core.matches(match_id),
  minute smallint not null,
  second smallint,
  team_id uuid references core.teams(team_id),
  event_type text not null,
  player_id uuid,
  player_name text,
  detail text,
  event_sequence int,
  provider_event_id text,
  source_system text not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists core.stat_definitions (
  stat_code text primary key,
  description text not null,
  unit text not null,
  expected_range_min numeric,
  expected_range_max numeric,
  preferred_source_system text
);

create table if not exists core.match_team_stats (
  match_id uuid not null references core.matches(match_id),
  team_id uuid not null references core.teams(team_id),
  stat_code text not null references core.stat_definitions(stat_code),
  value_numeric numeric,
  value_text text,
  unit text,
  source_system text not null,
  provider_stat_key text,
  definition_version text,
  as_of_fetched_at timestamptz,
  source_last_updated_at timestamptz,
  is_official bool not null default false,
  is_derived bool not null default false,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key (match_id, team_id, stat_code, source_system)
);

create table if not exists core.source_id_map (
  source_system text not null,
  entity_type text not null,
  external_id text not null,
  internal_id uuid not null,
  first_seen_at timestamptz not null default now(),
  last_seen_at timestamptz not null default now(),
  primary key (source_system, entity_type, external_id)
);

create table if not exists core.match_aliases (
  match_id uuid not null references core.matches(match_id),
  source_system text not null,
  external_match_id text not null,
  confidence numeric(4,3) not null,
  match_key_fingerprint text not null,
  matched_at timestamptz not null default now(),
  primary key (source_system, external_match_id)
);

create table if not exists core.reconcile_conflicts (
  conflict_id bigserial primary key,
  source_system text not null,
  entity_type text not null,
  external_id text not null,
  attempted_internal_id uuid not null,
  existing_internal_id uuid not null,
  detected_at timestamptz not null default now(),
  reason text not null
);

create table if not exists mart.fact_match_team (
  match_id uuid not null,
  team_id uuid not null,
  possession_pct numeric,
  shots_total int,
  shots_on_target int,
  corners int,
  fouls int,
  offsides int,
  yellow_cards int,
  red_cards int,
  xg numeric,
  xga numeric,
  xgot numeric,
  npxg numeric,
  primary key (match_id, team_id)
);

create table if not exists mart.fact_match_events (
  match_id uuid not null,
  event_sequence int not null,
  minute smallint not null,
  second smallint,
  event_type text not null,
  team_id uuid,
  player_name text,
  detail text,
  primary key (match_id, event_sequence)
);

create index if not exists idx_raw_api_responses_fetched_at on raw.api_responses(fetched_at);
create index if not exists idx_core_matches_kickoff on core.matches(kickoff_utc);
create index if not exists idx_core_matches_comp_season on core.matches(competition_id, season_id);
create index if not exists idx_core_match_team_stats_match on core.match_team_stats(match_id);
create index if not exists idx_core_source_id_map_internal on core.source_id_map(internal_id);

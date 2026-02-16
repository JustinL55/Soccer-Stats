from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import NAMESPACE_URL, uuid5

import psycopg


def _stable_uuid(entity_type: str, source_system: str, external_id: str) -> str:
    return str(uuid5(NAMESPACE_URL, f"{entity_type}:{source_system}:{external_id}"))


def upsert_competitions_from_payload(conn: psycopg.Connection, source_system: str, payload: dict[str, Any]) -> int:
    comps = payload.get("competitions", [])
    inserted = 0
    with conn.cursor() as cur:
        for c in comps:
            external_id = str(c.get("id"))
            if not external_id:
                continue
            competition_id = _stable_uuid("COMPETITION", source_system, external_id)
            cur.execute(
                """
                insert into core.competitions (competition_id, name, country, type, created_at, updated_at)
                values (%s, %s, %s, %s, now(), now())
                on conflict (competition_id)
                do update set
                  name = excluded.name,
                  country = excluded.country,
                  type = excluded.type,
                  updated_at = now();
                """,
                (
                    competition_id,
                    c.get("name"),
                    (c.get("area") or {}).get("name"),
                    "LEAGUE" if c.get("type") == "LEAGUE" else "CUP",
                ),
            )
            cur.execute(
                """
                insert into core.source_id_map (source_system, entity_type, external_id, internal_id, first_seen_at, last_seen_at)
                values (%s, 'COMPETITION', %s, %s, now(), now())
                on conflict (source_system, entity_type, external_id)
                do update set last_seen_at = now();
                """,
                (source_system, external_id, competition_id),
            )
            inserted += 1
    return inserted


def upsert_matches_snapshot(conn: psycopg.Connection, source_system: str, payload: dict[str, Any]) -> int:
    matches = payload.get("matches", [])
    upserted = 0
    with conn.cursor() as cur:
        for m in matches:
            external_id = str(m.get("id"))
            if not external_id:
                continue
            match_id = _stable_uuid("MATCH", source_system, external_id)
            competition_external = str((m.get("competition") or {}).get("id") or "")
            season_external = str((m.get("season") or {}).get("id") or "")
            home_external = str((m.get("homeTeam") or {}).get("id") or "")
            away_external = str((m.get("awayTeam") or {}).get("id") or "")

            competition_id = _stable_uuid("COMPETITION", source_system, competition_external) if competition_external else None
            season_id = _stable_uuid("SEASON", source_system, season_external) if season_external else None
            home_team_id = _stable_uuid("TEAM", source_system, home_external) if home_external else None
            away_team_id = _stable_uuid("TEAM", source_system, away_external) if away_external else None

            if home_team_id:
                cur.execute(
                    """
                    insert into core.teams (team_id, name, short_name, country)
                    values (%s, %s, %s, %s)
                    on conflict (team_id) do update
                    set name = excluded.name,
                        short_name = excluded.short_name,
                        country = excluded.country;
                    """,
                    (
                        home_team_id,
                        (m.get("homeTeam") or {}).get("name"),
                        (m.get("homeTeam") or {}).get("shortName"),
                        (m.get("area") or {}).get("name"),
                    ),
                )
                cur.execute(
                    """
                    insert into core.source_id_map (source_system, entity_type, external_id, internal_id, first_seen_at, last_seen_at)
                    values (%s, 'TEAM', %s, %s, now(), now())
                    on conflict (source_system, entity_type, external_id)
                    do update set last_seen_at = now();
                    """,
                    (source_system, home_external, home_team_id),
                )

            if away_team_id:
                cur.execute(
                    """
                    insert into core.teams (team_id, name, short_name, country)
                    values (%s, %s, %s, %s)
                    on conflict (team_id) do update
                    set name = excluded.name,
                        short_name = excluded.short_name,
                        country = excluded.country;
                    """,
                    (
                        away_team_id,
                        (m.get("awayTeam") or {}).get("name"),
                        (m.get("awayTeam") or {}).get("shortName"),
                        (m.get("area") or {}).get("name"),
                    ),
                )
                cur.execute(
                    """
                    insert into core.source_id_map (source_system, entity_type, external_id, internal_id, first_seen_at, last_seen_at)
                    values (%s, 'TEAM', %s, %s, now(), now())
                    on conflict (source_system, entity_type, external_id)
                    do update set last_seen_at = now();
                    """,
                    (source_system, away_external, away_team_id),
                )

            if season_id and competition_id:
                season = m.get("season") or {}
                cur.execute(
                    """
                    insert into core.seasons (season_id, competition_id, season_name, start_date, end_date)
                    values (%s, %s, %s, %s, %s)
                    on conflict (season_id) do update
                    set competition_id = excluded.competition_id,
                        season_name = excluded.season_name,
                        start_date = excluded.start_date,
                        end_date = excluded.end_date;
                    """,
                    (
                        season_id,
                        competition_id,
                        f"{season.get('startDate', '')[:4]}/{season.get('endDate', '')[2:4]}" if season.get("startDate") and season.get("endDate") else None,
                        season.get("startDate"),
                        season.get("endDate"),
                    ),
                )
                cur.execute(
                    """
                    insert into core.source_id_map (source_system, entity_type, external_id, internal_id, first_seen_at, last_seen_at)
                    values (%s, 'SEASON', %s, %s, now(), now())
                    on conflict (source_system, entity_type, external_id)
                    do update set last_seen_at = now();
                    """,
                    (source_system, season_external, season_id),
                )

            score = m.get("score") or {}
            full_time = score.get("fullTime") or {}
            half_time = score.get("halfTime") or {}

            kickoff = m.get("utcDate")
            kickoff_utc = datetime.fromisoformat(kickoff.replace("Z", "+00:00")).astimezone(timezone.utc) if kickoff else None

            cur.execute(
                """
                insert into core.matches (
                  match_id, competition_id, season_id, kickoff_utc, stage, status,
                  home_team_id, away_team_id, home_goals, away_goals,
                  ht_home_goals, ht_away_goals, went_extra_time, went_penalties,
                  venue, created_at, updated_at
                ) values (
                  %s, %s, %s, %s, %s, %s,
                  %s, %s, %s, %s,
                  %s, %s, %s, %s,
                  %s, now(), now()
                )
                on conflict (match_id) do update
                set competition_id = excluded.competition_id,
                    season_id = excluded.season_id,
                    kickoff_utc = excluded.kickoff_utc,
                    stage = excluded.stage,
                    status = excluded.status,
                    home_team_id = excluded.home_team_id,
                    away_team_id = excluded.away_team_id,
                    home_goals = excluded.home_goals,
                    away_goals = excluded.away_goals,
                    ht_home_goals = excluded.ht_home_goals,
                    ht_away_goals = excluded.ht_away_goals,
                    went_extra_time = excluded.went_extra_time,
                    went_penalties = excluded.went_penalties,
                    venue = excluded.venue,
                    updated_at = now();
                """,
                (
                    match_id,
                    competition_id,
                    season_id,
                    kickoff_utc,
                    m.get("stage") or "League",
                    m.get("status"),
                    home_team_id,
                    away_team_id,
                    full_time.get("home"),
                    full_time.get("away"),
                    half_time.get("home"),
                    half_time.get("away"),
                    score.get("duration") == "EXTRA_TIME",
                    score.get("winner") == "DRAW" and score.get("duration") == "PENALTY_SHOOTOUT",
                    (m.get("venue") or ""),
                ),
            )

            cur.execute(
                """
                insert into core.source_id_map (source_system, entity_type, external_id, internal_id, first_seen_at, last_seen_at)
                values (%s, 'MATCH', %s, %s, now(), now())
                on conflict (source_system, entity_type, external_id)
                do update set last_seen_at = now();
                """,
                (source_system, external_id, match_id),
            )
            upserted += 1
    return upserted

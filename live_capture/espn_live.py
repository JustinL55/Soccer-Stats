"""ESPN live match state + box-score parsing."""
from __future__ import annotations

from lc_common import to_float

STAT_FIELDS = {
    "totalShots": "shots",
    "shotsOnTarget": "shots_on_target",
    "possessionPct": "possession_pct",
    "wonCorners": "corners",
    "foulsCommitted": "fouls",
    "yellowCards": "yellow_cards",
    "redCards": "red_cards",
    "saves": "saves",
    "offsides": "offsides",
    "blockedShots": "blocked_shots",
    "totalPasses": "passes",
    "accuratePasses": "accurate_passes",
    "penaltyKickShots": "penalty_kicks",
}


def _score(c):
    s = c.get("score")
    if isinstance(s, dict):
        s = s.get("displayValue", s.get("value"))
    v = to_float(s)
    return int(v) if v is not None else None


def parse_summary(match: dict, data: dict, feed_seen_utc: str, request_started_utc: str,
                  latency_ms: float | None, http_status: int | None) -> dict:
    header = (data or {}).get("header") or {}
    comp = (header.get("competitions") or [{}])[0]
    status = comp.get("status") or {}
    stype = status.get("type") or {}
    comps = {c.get("homeAway"): c for c in comp.get("competitors", [])}
    home, away = comps.get("home", {}), comps.get("away", {})

    stats = {}
    for t in ((data or {}).get("boxscore") or {}).get("teams", []):
        ha = t.get("homeAway")
        if ha not in ("home", "away"):
            name = (t.get("team") or {}).get("displayName")
            ha = "home" if name == (home.get("team") or {}).get("displayName") else "away"
        stats[ha] = {s.get("name"): s.get("displayValue") for s in t.get("statistics", [])}
    # Pre-match summaries carry season stats (goalDifference, totalGoals, ...) rather than match stats.
    live_stats = any(k in (stats.get(side) or {}) for side in ("home", "away") for k in STAT_FIELDS)

    row = {
        "feed_seen_utc": feed_seen_utc,
        "request_started_utc": request_started_utc,
        "request_latency_ms": round(latency_ms, 1) if latency_ms is not None else None,
        "http_status": http_status,
        "match_id": match["match_id"],
        "league": match["league"],
        "espn_event_id": match["espn_event_id"],
        "home_team": (home.get("team") or {}).get("displayName") or match.get("home_team"),
        "away_team": (away.get("team") or {}).get("displayName") or match.get("away_team"),
        "status_name": stype.get("name"),
        "status_state": stype.get("state"),
        "status_detail": stype.get("shortDetail") or stype.get("detail"),
        "completed": bool(stype.get("completed")),
        "period": status.get("period"),
        "display_clock": status.get("displayClock"),
        "clock_seconds": to_float(status.get("clock")),
        "home_score": _score(home),
        "away_score": _score(away),
        "match_stats_available": live_stats,
        "key_events_count": len((data or {}).get("keyEvents") or []),
    }
    for src, dst in STAT_FIELDS.items():
        for side in ("home", "away"):
            v = (stats.get(side) or {}).get(src) if live_stats else None
            row[f"{side}_{dst}"] = to_float(v)
    # Latest key event (provider wallclock, not our first-seen time).
    ke = (data or {}).get("keyEvents") or []
    last = ke[-1] if ke else None
    row["last_key_event_type"] = ((last or {}).get("type") or {}).get("text") if last else None
    row["last_key_event_clock"] = ((last or {}).get("clock") or {}).get("displayValue") if last else None
    row["last_key_event_wallclock_utc"] = (last or {}).get("wallclock") if last else None
    row["source"] = "espn_summary"
    return row


def error_row(match: dict, feed_seen_utc: str, request_started_utc: str, http_status, err) -> dict:
    return {
        "feed_seen_utc": feed_seen_utc,
        "request_started_utc": request_started_utc,
        "http_status": http_status,
        "match_id": match["match_id"],
        "league": match["league"],
        "espn_event_id": match["espn_event_id"],
        "status_name": None,
        "source": "espn_summary",
        "error": str(err)[:300],
    }

"""Fixture discovery and cross-venue resolution (ESPN <-> Polymarket <-> Kalshi)."""
from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from lc_common import (ESPN, GAMMA, KALSHI, HERE, best_candidate, get_json, kalshi_date,
                       parse_utc, sim, split_title, team_names, iso_utc)

PT = ZoneInfo("America/Los_Angeles")


def load_registry(path=None) -> dict:
    path = path or (HERE / "leagues.json")
    data = json.loads(open(path).read())
    return data["leagues"]


def select_leagues(registry: dict, leagues: str | None) -> dict:
    if leagues in (None, "", "enabled"):
        return {k: v for k, v in registry.items() if v.get("enabled", True)}
    if leagues == "all":
        return dict(registry)
    out = {}
    for k in [x.strip() for x in leagues.split(",") if x.strip()]:
        if k not in registry:
            raise SystemExit(f"unknown league '{k}'. Known: {', '.join(registry)}")
        out[k] = registry[k]
    return out


def espn_fixtures(league: str, cfg: dict, start: datetime, end: datetime) -> list[dict]:
    """ESPN fixtures with kickoff in [start, end]. Queries each UTC day in the range."""
    seen = {}
    day = start.astimezone(timezone.utc).date() - timedelta(days=1)
    last = end.astimezone(timezone.utc).date() + timedelta(days=1)
    while day <= last:
        st, data, _, _ = get_json(f"{ESPN}/{cfg['espn']}/scoreboard", {"dates": day.strftime("%Y%m%d"), "limit": 500})
        if st == 200 and isinstance(data, dict):
            for e in data.get("events", []):
                seen[e["id"]] = e
        day += timedelta(days=1)
    rows = []
    for e in seen.values():
        ko = parse_utc(e.get("date"))
        if ko is None or not (start <= ko <= end):
            continue
        c = e["competitions"][0]
        comps = {t.get("homeAway"): t for t in c.get("competitors", [])}
        if "home" not in comps or "away" not in comps:
            continue
        status = e.get("status", {}).get("type", {})
        rows.append({
            "league": league,
            "espn_league": cfg["espn"],
            "espn_event_id": str(e["id"]),
            "match_id": f"soccer:{league}:espn:{e['id']}",
            "kickoff_utc": iso_utc(ko),
            "kickoff_pt": ko.astimezone(PT).isoformat(),
            "home_team": comps["home"]["team"].get("displayName"),
            "away_team": comps["away"]["team"].get("displayName"),
            "home_names": team_names(comps["home"]),
            "away_names": team_names(comps["away"]),
            "status_name": status.get("name"),
            "status_state": status.get("state"),
            "completed": bool(status.get("completed")),
            "time_valid": c.get("timeValid"),
        })
    rows.sort(key=lambda r: r["kickoff_utc"])
    return rows


def polymarket_events(cfg: dict) -> list[dict]:
    out, off = [], 0
    prefix = re.escape(cfg.get("poly_slug_prefix") or "")
    pat = re.compile(rf"^{prefix}-[a-z0-9]+-[a-z0-9]+-\d{{4}}-\d{{2}}-\d{{2}}$")
    for _ in range(20):
        st, data, _, _ = get_json(f"{GAMMA}/events", {"series_id": cfg["poly_series"], "closed": "false", "limit": 100, "offset": off})
        if st != 200 or not isinstance(data, list):
            break
        out += [e for e in data if pat.match(e.get("slug", ""))]
        if len(data) < 100:
            break
        off += 100
    return out


def kalshi_events(cfg: dict) -> tuple[list[dict], dict]:
    evs, cursor = [], None
    for _ in range(20):
        p = {"series_ticker": cfg["kalshi_series"], "status": "open", "with_nested_markets": "true", "limit": 200}
        if cursor:
            p["cursor"] = cursor
        st, data, _, _ = get_json(f"{KALSHI}/events", p)
        if st != 200 or not isinstance(data, dict):
            break
        evs += data.get("events", [])
        cursor = data.get("cursor")
        if not cursor or not data.get("events"):
            break
    markets = {}
    for e in evs:
        markets[e["event_ticker"]] = e.get("markets") or []
    return evs, markets


def poly_tokens(p: dict) -> dict:
    """Map outcome (home/draw/away) -> YES/NO token ids for a Polymarket match event."""
    toks = {}
    th, ta = split_title(p.get("title"), " vs. ")
    for m in p.get("markets", []):
        if m.get("sportsMarketType") not in (None, "moneyline"):
            continue
        slug = m.get("slug", "") or ""
        g = m.get("groupItemTitle") or ""
        if slug.endswith("-draw") or "draw" in (m.get("question") or "").lower() or g.lower().startswith("draw"):
            out = "draw"
        else:
            out = "home" if sim(g, th) >= sim(g, ta) else "away"
        ids = m.get("clobTokenIds")
        ids = json.loads(ids) if isinstance(ids, str) else (ids or [])
        if len(ids) < 1:
            continue
        toks[out] = {
            "market_id": m.get("id"),
            "condition_id": m.get("conditionId"),
            "market_slug": slug,
            "yes_token": str(ids[0]),
            "no_token": str(ids[1]) if len(ids) > 1 else None,
            "accepting_orders": m.get("acceptingOrders"),
            "closed": m.get("closed"),
        }
    return toks


def kalshi_tickers(k: dict, markets: list[dict]) -> dict:
    out = {}
    th, ta = split_title(k.get("title"), " vs ")
    for m in markets:
        ys = (m.get("yes_sub_title") or "").strip()
        if ys.lower() in ("tie", "draw"):
            o = "draw"
        else:
            o = "home" if sim(ys, th) >= sim(ys, ta) else "away"
        out[o] = {"ticker": m["ticker"], "status": m.get("status"), "yes_sub_title": ys}
    return out


def resolve(fixtures: list[dict], registry: dict) -> list[dict]:
    """Attach Polymarket token ids and Kalshi tickers to each ESPN fixture."""
    cache = {}
    for lg in sorted({f["league"] for f in fixtures}):
        cfg = registry[lg]
        pe = polymarket_events(cfg)
        ke, km = kalshi_events(cfg)
        cache[lg] = (pe, ke, km)
    for f in fixtures:
        pe, ke, km = cache[f["league"]]
        day = f["kickoff_utc"][:10]
        bp = best_candidate(day, f["home_names"], f["away_names"], pe,
                            lambda p: split_title(p.get("title"), " vs. "),
                            lambda p: (p.get("startTime") or p.get("slug", "")[-10:])[:10])
        bk = best_candidate(day, f["home_names"], f["away_names"], ke,
                            lambda k: split_title(k.get("title"), " vs "),
                            lambda k: kalshi_date(k.get("event_ticker", "")))
        notes = []
        if bp and bp["ok"]:
            p = bp["item"]
            f["polymarket_event_slug"] = p.get("slug")
            f["polymarket_event_id"] = p.get("id")
            f["polymarket"] = poly_tokens(p)
            f["polymarket_score"] = round(bp["score"], 3)
        else:
            f["polymarket_event_slug"] = None
            f["polymarket"] = {}
            if bp:
                notes.append(f"polymarket_weak_candidate:{bp['item'].get('slug')}:{bp['score']:.2f}")
        if bk and bk["ok"]:
            k = bk["item"]
            f["kalshi_event_ticker"] = k.get("event_ticker")
            f["kalshi"] = kalshi_tickers(k, km.get(k["event_ticker"], []) or k.get("markets") or [])
            f["kalshi_score"] = round(bk["score"], 3)
        else:
            f["kalshi_event_ticker"] = None
            f["kalshi"] = {}
            if bk:
                notes.append(f"kalshi_weak_candidate:{bk['item'].get('event_ticker')}:{bk['score']:.2f}")
        f["resolve_notes"] = ";".join(notes) or None
    # Unassign collisions: two fixtures claiming the same market event.
    for key, sub in (("polymarket_event_slug", "polymarket"), ("kalshi_event_ticker", "kalshi")):
        groups = {}
        for f in fixtures:
            if f.get(key):
                groups.setdefault((f["league"], f[key]), []).append(f)
        for _, grp in groups.items():
            if len(grp) > 1:
                sk = "polymarket_score" if sub == "polymarket" else "kalshi_score"
                grp.sort(key=lambda r: -(r.get(sk) or 0))
                for r in grp[1:]:
                    r["resolve_notes"] = ";".join(x for x in [r.get("resolve_notes"), f"{key}_collision:{r[key]}"] if x)
                    r[key] = None
                    r[sub] = {}
    return fixtures


def discover(registry: dict, start: datetime, end: datetime, do_resolve=True) -> list[dict]:
    fixtures = []
    for lg, cfg in registry.items():
        fixtures += espn_fixtures(lg, cfg, start, end)
    fixtures.sort(key=lambda r: r["kickoff_utc"])
    if do_resolve and fixtures:
        resolve(fixtures, registry)
    return fixtures

#!/usr/bin/env python3
"""Track A historical pipeline: synced soccer fixtures + Polymarket observations.

Stages (all resumable; cached responses are reused):
  1. discover  ESPN scoreboards, Polymarket Gamma events, Kalshi events/markets
  2. match     canonical fixture crosswalk (ESPN <-> Polymarket <-> Kalshi)
  3. events    ESPN match summaries -> match_events
  4. poly      Polymarket trades + 1-minute price history per matched fixture
  5. build     public Parquet tables, joined timeline, event windows
  6. validate  dataset_v0_1/validation_report.json

Kalshi raw data is intentionally NOT written by this script. Use
scripts/fetch_kalshi.py to pull it locally (Kalshi terms restrict redistribution).

Usage:
  python scripts/build_historical.py                 # all stages
  python scripts/build_historical.py --poly-months 2026-12
  python scripts/build_historical.py --stages build,validate
"""
import argparse, json, re, sys, time, unicodedata, collections, threading
from datetime import datetime, timezone, date
from difflib import SequenceMatcher
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sm_http import (ROOT, CACHE, KALSHI, GAMMA, POLY_DATA, ESPN, RateLimiter,
                     get_json, write_json_atomic, read_json)

OUT = ROOT / "dataset_v0_1"
PUB = OUT / "public"
LOG = ROOT / "logs" / "build_historical.log"
SEASON = "2026-27"
COMPS = {
    "epl": {"espn": "eng.1", "poly_series": "10188", "kalshi_series": "KXEPLGAME"},
    "ucl": {"espn": "uefa.champions", "poly_series": "10204", "kalshi_series": "KXUCLGAME"},
}
SEASON_MONTHS = ["202607", "202608", "202609", "202610", "202611", "202612", "202701"]
PREV_MONTHS = ["202507", "202508", "202509", "202510", "202511", "202512",
               "202601", "202602", "202603", "202604", "202605", "202606"]
# Observation window kept around each match (relative to scheduled kickoff).
WIN_BEFORE_S = 15 * 60
WIN_AFTER_S = 3 * 3600

_log_lock = threading.Lock()
def log(msg):
    line = f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} {msg}"
    with _log_lock:
        print(line, flush=True)
        LOG.parent.mkdir(parents=True, exist_ok=True)
        with open(LOG, "a") as f:
            f.write(line + "\n")

def ts_utc(s):
    return pd.Timestamp(s).tz_convert("UTC") if pd.Timestamp(s).tzinfo else pd.Timestamp(s, tz="UTC")

# ---------------------------------------------------------------- discovery
def discover(refresh=False):
    d = CACHE / "discovery"
    d.mkdir(parents=True, exist_ok=True)
    for comp, cfg in COMPS.items():
        for label, months in [("2026", SEASON_MONTHS), ("2025", PREV_MONTHS)]:
            p = d / f"espn_{comp}_{label}.json"
            if p.exists() and not refresh:
                continue
            allev = {}
            for m in months:
                st, data = get_json(f"{ESPN}/{cfg['espn']}/scoreboard", {"dates": m, "limit": 500}, log=log)
                if st != 200:
                    raise RuntimeError(f"ESPN scoreboard {comp} {m}: {st} {data}")
                for e in data.get("events", []):
                    allev[e["id"]] = e
            write_json_atomic(p, list(allev.values()))
            log(f"discover espn {comp} {label}: {len(allev)} events")
        p = d / f"poly_{comp}.json"
        if refresh or not p.exists():
            allev, cursor = {}, None
            for _ in range(500):
                params = {"series_id": cfg["poly_series"], "limit": 100}
                if cursor:
                    params["after_cursor"] = cursor
                st, data = get_json(f"{GAMMA}/events/keyset", params, log=log)
                if st != 200:
                    raise RuntimeError(f"Gamma keyset {comp}: {st} {data}")
                evs = data.get("events", [])
                new = sum(1 for e in evs if e["id"] not in allev)
                for e in evs:
                    allev[e["id"]] = e
                cursor = data.get("next_cursor")
                if not evs or not cursor or new == 0:
                    break
            write_json_atomic(p, list(allev.values()))
            log(f"discover polymarket {comp}: {len(allev)} events")
        s = cfg["kalshi_series"]
        p = d / f"kalshi_{comp}_events.json"
        if refresh or not p.exists():
            allev, cursor = {}, None
            lim = RateLimiter(0.25)
            for _ in range(100):
                params = {"series_ticker": s, "limit": 200}
                if cursor:
                    params["cursor"] = cursor
                st, data = get_json(f"{KALSHI}/events", params, limiter=lim, log=log)
                if st != 200:
                    raise RuntimeError(f"Kalshi events {s}: {st} {data}")
                for e in data.get("events", []):
                    allev[e["event_ticker"]] = e
                cursor = data.get("cursor")
                if not cursor:
                    break
            write_json_atomic(p, list(allev.values()))
            log(f"discover kalshi {comp}: {len(allev)} events")
        p = d / f"kalshi_{comp}_markets.json"
        if refresh or not p.exists():
            mk = {}
            lim = RateLimiter(0.25)
            for path in ["/markets", "/historical/markets"]:
                cursor = None
                for _ in range(100):
                    params = {"series_ticker": s, "limit": 1000}
                    if cursor:
                        params["cursor"] = cursor
                    st, data = get_json(f"{KALSHI}{path}", params, limiter=lim, log=log)
                    if st != 200:
                        raise RuntimeError(f"Kalshi {path} {s}: {st} {data}")
                    for m in data.get("markets", []):
                        mk[m["ticker"]] = m
                    cursor = data.get("cursor")
                    if not cursor:
                        break
            write_json_atomic(p, list(mk.values()))
            log(f"discover kalshi {comp}: {len(mk)} markets")

# ---------------------------------------------------------------- matching
MON = {m: i for i, m in enumerate(["JAN","FEB","MAR","APR","MAY","JUN","JUL","AUG","SEP","OCT","NOV","DEC"], 1)}
def kalshi_date(t):
    m = re.search(r"-(\d{2})([A-Z]{3})(\d{2})", t)
    return f"20{m.group(1)}-{MON[m.group(2)]:02d}-{m.group(3)}"

STOP = {"fc","afc","cf","sk","fk","sc","ac","as","ssc","club","the","de","kv","cs","if","bk","cd","ud","sd","calcio"}
def norm(s):
    s = unicodedata.normalize("NFKD", s or "")
    s = "".join(c for c in s if not unicodedata.combining(c)).lower()
    s = s.replace("ø", "o").replace("ß", "ss").replace("&", " and ")
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    out = " ".join(t for t in s.split() if t not in STOP)
    return ALIASES.get(out, out)

def sim(a, b):
    a, b = norm(a), norm(b)
    if not a or not b:
        return 0.0
    r = SequenceMatcher(None, a, b).ratio()
    ta, tb = set(a.split()), set(b.split())
    inter = len(ta & tb)
    j = inter / len(ta | tb)
    cont = inter / min(len(ta), len(tb))
    return max(r, j, 0.9 * cont if cont == 1 else 0.5 * cont)

# Applied after normalization (lowercase, accents and club suffixes removed).
ALIASES = {
    "athletic": "bilbao",  # ESPN "Athletic Club"; "club" is stripped as a suffix
    "kairat almaty": "qairat",
    "paris saint germain": "psg",
}

def split_title(t, sep):
    t = t or ""
    # Kalshi knockout titles can carry a prefix ("Reg Time: PSG vs Arsenal") or a suffix
    # ("Arsenal vs Newcastle: Game Winner?").
    if ":" in t:
        head, tail = t.split(":", 1)
        t = tail if " vs " in tail else head
    parts = t.split(sep)
    return (parts[0].strip(), parts[1].strip()) if len(parts) == 2 else (t, "")

def team_names(t):
    tm = t["team"]
    return [tm.get(k) for k in ("displayName", "shortDisplayName", "name", "location") if tm.get(k)]

def best_candidate(d, home_names, away_names, items, title_fn, date_fn):
    scored = []
    dd0 = date.fromisoformat(d)
    for it in items:
        dd = date_fn(it)
        if not dd or abs((date.fromisoformat(dd) - dd0).days) > 1:
            continue
        th, ta = title_fn(it)
        s_same = max(sim(x, th) for x in home_names) + max(sim(x, ta) for x in away_names)
        s_swap = max(sim(x, ta) for x in home_names) + max(sim(x, th) for x in away_names)
        scored.append((max(s_same, s_swap), s_same >= s_swap, it))
    scored.sort(key=lambda z: -z[0])
    if not scored:
        return None
    best = scored[0]
    second = scored[1][0] if len(scored) > 1 else 0.0
    ok = best[0] >= 1.3 and best[0] - second >= 0.25 and best[1]
    return {"item": best[2], "score": best[0], "margin": best[0] - second, "same_orientation": best[1], "ok": ok}

def poly_base_events(comp):
    ev = read_json(CACHE / "discovery" / f"poly_{comp}.json")
    return [e for e in ev if re.match(rf"^{comp}-[a-z0-9]+-[a-z0-9]+-\d{{4}}-\d{{2}}-\d{{2}}$", e.get("slug", ""))]

def match_fixtures(season_label="2026"):
    rows = []
    stats = {}
    for comp in COMPS:
        espn = read_json(CACHE / "discovery" / f"espn_{comp}_{season_label}.json")
        completed = [e for e in espn if e["status"]["type"].get("completed")]
        base = poly_base_events(comp)
        kal = read_json(CACHE / "discovery" / f"kalshi_{comp}_events.json")
        km = read_json(CACHE / "discovery" / f"kalshi_{comp}_markets.json")
        kmarkets = collections.defaultdict(list)
        for m in km:
            kmarkets[m["event_ticker"]].append(m)
        st = collections.Counter(espn_completed=len(completed))
        for e in sorted(completed, key=lambda e: e["date"]):
            c = e["competitions"][0]["competitors"]
            H = [t for t in c if t["homeAway"] == "home"][0]
            A = [t for t in c if t["homeAway"] == "away"][0]
            d = e["date"][:10]
            bp = best_candidate(d, team_names(H), team_names(A), base,
                                lambda p: split_title(p["title"], " vs. "),
                                lambda p: (p.get("startTime") or p["slug"][-10:])[:10])
            bk = best_candidate(d, team_names(H), team_names(A), kal,
                                lambda k: split_title(k["title"], " vs "),
                                lambda k: kalshi_date(k["event_ticker"]))
            season = "2026-27" if season_label == "2026" else "2025-26"
            row = {
                "match_id": f"soccer:{comp}:{season}:espn:{e['id']}",
                "competition": comp,
                "season": season,
                "kickoff_utc": ts_utc(e["date"]),
                "home_team": H["team"]["displayName"],
                "away_team": A["team"]["displayName"],
                "home_score": int(H["score"]) if H.get("score") not in (None, "") else None,
                "away_score": int(A["score"]) if A.get("score") not in (None, "") else None,
                "espn_event_id": e["id"],
                "espn_status": e["status"]["type"]["name"],
            }
            notes = []
            p = bp["item"] if bp and bp["ok"] else None
            k = bk["item"] if bk and bk["ok"] else None
            if p is not None:
                st["poly_matched"] += 1
                ml = [m for m in p.get("markets", []) if m.get("sportsMarketType") == "moneyline"]
                toks = {}
                for m in ml:
                    slug = m.get("slug", "")
                    if slug.endswith("-draw") or "draw" in (m.get("question") or "").lower():
                        out = "draw"
                    else:
                        # slug order is home-away; compare group title to event title halves
                        th, ta = split_title(p["title"], " vs. ")
                        g = m.get("groupItemTitle") or ""
                        out = "home" if sim(g, th) >= sim(g, ta) else "away"
                    toks[out] = {
                        "market_id": m["id"], "condition_id": m.get("conditionId"),
                        "yes_token": json.loads(m["clobTokenIds"])[0] if m.get("clobTokenIds") else None,
                        "no_token": json.loads(m["clobTokenIds"])[1] if m.get("clobTokenIds") else None,
                        "yes_settlement": (json.loads(m["outcomePrices"])[0] if m.get("outcomePrices") else None),
                        "slug": slug,
                    }
                row["polymarket_event_slug"] = p["slug"]
                row["polymarket_event_id"] = p["id"]
                row["polymarket_title"] = p["title"]
                row["polymarket_score"] = p.get("score")
                row["_poly"] = toks
                row["polymarket_token_ids"] = json.dumps({o: toks[o]["yes_token"] for o in ("home", "draw", "away") if o in toks})
                if p.get("startTime") and ts_utc(p["startTime"]) != row["kickoff_utc"]:
                    notes.append("polymarket_kickoff_differs")
                if p.get("score") and row["home_score"] is not None and p.get("score") != f"{row['home_score']}-{row['away_score']}":
                    notes.append("polymarket_score_differs")
            else:
                row["polymarket_event_slug"] = None
                row["polymarket_token_ids"] = None
                row["_poly"] = {}
                if bp:
                    notes.append(f"polymarket_weak_candidate:{bp['item']['slug']}:{bp['score']:.2f}")
            if k is not None:
                st["kalshi_matched"] += 1
                ms = kmarkets.get(k["event_ticker"], [])
                kt = {}
                th, ta = split_title(k["title"], " vs ")
                for m in ms:
                    ys = m.get("yes_sub_title") or ""
                    if ys.strip().lower() == "tie":
                        out = "draw"
                    else:
                        out = "home" if sim(ys, th) >= sim(ys, ta) else "away"
                    kt[out] = {"ticker": m["ticker"], "result": m.get("result") or None, "yes_sub_title": ys}
                row["kalshi_event_ticker"] = k["event_ticker"]
                row["kalshi_title"] = k["title"]
                row["_kalshi"] = kt
                row["kalshi_market_tickers"] = json.dumps({o: kt[o]["ticker"] for o in ("home", "draw", "away") if o in kt})
            else:
                row["kalshi_event_ticker"] = None
                row["kalshi_market_tickers"] = None
                row["_kalshi"] = {}
                if bk:
                    notes.append(f"kalshi_weak_candidate:{bk['item']['event_ticker']}:{bk['score']:.2f}")
            if p is not None and k is not None:
                st["all3_matched"] += 1
            conf = 0.0
            if p is not None and k is not None:
                conf = min(1.0, min(bp["score"], bk["score"]) / 2.0)
                if "polymarket_kickoff_differs" in notes or "polymarket_score_differs" in notes:
                    conf = min(conf, 0.8)
            elif p is not None or k is not None:
                conf = 0.5
            row["match_confidence"] = round(conf, 3)
            row["match_notes"] = ";".join(notes) if notes else None
            row["_poly_score"] = round(bp["score"], 3) if bp else None
            row["_kalshi_score"] = round(bk["score"], 3) if bk else None
            rows.append(row)
        # Resolve collisions (two fixtures claiming one market event): keep the higher-scoring
        # assignment and unassign the other, recording a note. Only relevant for alias-heavy seasons.
        for key, src, score_key in (("polymarket_event_slug", "_poly", "_poly_score"),
                                    ("kalshi_event_ticker", "_kalshi", "_kalshi_score")):
            groups = collections.defaultdict(list)
            for r in rows:
                if r["competition"] == comp and r[key]:
                    groups[r[key]].append(r)
            for val, grp in groups.items():
                if len(grp) < 2:
                    continue
                grp.sort(key=lambda r: -(r[score_key] or 0))
                for r in grp[1:]:
                    st[f"{key}_collision_unassigned"] += 1
                    r["match_notes"] = ";".join(x for x in [r["match_notes"], f"{key}_collision:{val}"] if x)
                    r[key] = None
                    r[src] = {}
                    if key == "polymarket_event_slug":
                        r["polymarket_token_ids"] = None
                    else:
                        r["kalshi_market_tickers"] = None
                    r["match_confidence"] = min(r["match_confidence"], 0.5)
        if season_label == "2025":
            st["poly_matched"] = sum(1 for r in rows if r["competition"] == comp and r["polymarket_event_slug"])
            st["kalshi_matched"] = sum(1 for r in rows if r["competition"] == comp and r["kalshi_event_ticker"])
            st["all3_matched"] = sum(1 for r in rows if r["competition"] == comp and r["polymarket_event_slug"] and r["kalshi_event_ticker"])
        stats[comp] = dict(st)
    return rows, stats

# ---------------------------------------------------------------- events
def fetch_summaries(rows):
    c = CACHE / "espn_summary"
    c.mkdir(parents=True, exist_ok=True)
    todo = [r for r in rows if not (c / f"{r['espn_event_id']}.json").exists()]
    log(f"espn summaries: {len(rows) - len(todo)} cached, {len(todo)} to fetch")
    def one(r):
        lg = COMPS[r["competition"]]["espn"]
        st, data = get_json(f"{ESPN}/{lg}/summary", {"event": r["espn_event_id"]}, log=log)
        if st != 200:
            return r["espn_event_id"], st
        write_json_atomic(c / f"{r['espn_event_id']}.json", data)
        return r["espn_event_id"], 200
    fails = []
    with ThreadPoolExecutor(6) as ex:
        for i, (eid, st) in enumerate(ex.map(one, todo), 1):
            if st != 200:
                fails.append((eid, st))
            if i % 50 == 0:
                log(f"espn summaries progress {i}/{len(todo)}")
    if fails:
        log(f"espn summary failures: {fails}")
    return fails

def build_events(rows):
    out = []
    recon = []
    for r in rows:
        p = CACHE / "espn_summary" / f"{r['espn_event_id']}.json"
        if not p.exists():
            continue
        d = read_json(p)
        ke = d.get("keyEvents") or []
        h = a = 0
        for seq, x in enumerate(ke):
            scoring = bool(x.get("scoringPlay", False))
            team = (x.get("team") or {}).get("displayName")
            if scoring:
                if team == r["home_team"]:
                    h += 1
                elif team == r["away_team"]:
                    a += 1
                else:
                    # fall back to team id match
                    pass
            wc = x.get("wallclock")
            text = x.get("text")
            out.append({
                "match_id": r["match_id"],
                "event_id": str(x["id"]),
                "event_seq": seq,
                "timestamp_utc": ts_utc(wc) if wc else pd.NaT,
                "timestamp_precision": "second" if wc else None,
                "feed_seen_utc": pd.NaT,
                "period": (x.get("period") or {}).get("number"),
                "clock_seconds": (x.get("clock") or {}).get("value"),
                "clock_display": (x.get("clock") or {}).get("displayValue") or None,
                "event_type": (x.get("type") or {}).get("type"),
                "team": team,
                "scoring_play": scoring,
                "var_mentioned": "VAR" in (text or ""),
                "score_home_after": h,
                "score_away_after": a,
                "text": text if text else None,
            })
        recon.append({"match_id": r["match_id"], "recon_home": h, "recon_away": a,
                      "final_home": r["home_score"], "final_away": r["away_score"]})
    ev = pd.DataFrame(out)
    if len(ev):
        ev["timestamp_utc"] = pd.to_datetime(ev["timestamp_utc"], utc=True).astype("datetime64[us, UTC]")
        ev["feed_seen_utc"] = pd.to_datetime(ev["feed_seen_utc"], utc=True).astype("datetime64[us, UTC]")
        ev = ev.sort_values(["match_id", "event_seq"], kind="stable").reset_index(drop=True)
    return ev, pd.DataFrame(recon)

# ---------------------------------------------------------------- polymarket
POLY_TRADE_KEEP = ["timestamp", "token_id", "condition_id", "size", "price", "side", "outcome", "transaction_hash"]

def fetch_poly_match(r, limiter):
    slug = r["polymarket_event_slug"]
    tdir = CACHE / "polymarket" / "trades"
    pdir = CACHE / "polymarket" / "prices"
    ko = int(r["kickoff_utc"].timestamp())
    status = {"slug": slug, "complete": True, "errors": []}
    for outcome, info in r["_poly"].items():
        cond = info["condition_id"]
        tp = tdir / f"{cond}.json"
        if not tp.exists():
            rows, cursor, pages, complete = [], None, 0, False
            while pages < 200:
                params = {"condition": cond, "limit": 1000}
                if cursor:
                    params["cursor"] = cursor
                st, data = get_json(f"{POLY_DATA}/trades", params, limiter=limiter, log=log)
                if st != 200 or not isinstance(data, dict):
                    status["errors"].append(f"trades {outcome}: {st} {str(data)[:120]}")
                    break
                page = data.get("data") or []
                rows.extend({k: x.get(k) for k in POLY_TRADE_KEEP} for x in page)
                pages += 1
                pg = data.get("pagination") or {}
                cursor = pg.get("next_cursor")
                if not pg.get("has_more") or not page:
                    complete = True
                    break
            if complete:
                write_json_atomic(tp, {"condition_id": cond, "pages": pages, "trades": rows})
            else:
                status["complete"] = False
        tok = info["yes_token"]
        pp = pdir / f"{tok}.json"
        cached = read_json(pp) if pp.exists() else None
        # Price history retention is tiered by age (1-min -> 5-min -> 1-hour -> none).
        # Retry coarser buckets when a cached response is empty and was not already tried at 1 hour.
        retry = cached is not None and not cached.get("data") and cached.get("buckets_tried", [60])[-1] != 3600
        if cached is None or retry:
            tried = [] if cached is None else list(cached.get("buckets_tried", [60]))
            got, ok = [], True
            for bucket in [60, 300, 3600]:
                if bucket in tried:
                    continue
                params = {"token_id": tok, "start": ko - WIN_BEFORE_S, "end": ko + WIN_AFTER_S, "bucket_seconds": bucket}
                st, data = get_json(f"{POLY_DATA}/prices-history", params, limiter=limiter, log=log)
                tried.append(bucket)
                if st == 200 and isinstance(data, dict):
                    got = data.get("data") or []
                    if got:
                        break
                else:
                    ok = False
                    status["errors"].append(f"prices {outcome}: {st} {str(data)[:120]}")
                    break
            if ok:
                write_json_atomic(pp, {"token_id": tok, "buckets_tried": tried, "data": got})
            else:
                status["complete"] = False
    return status

def fetch_polymarket(rows, months=None, workers=4):
    todo = [r for r in rows if r["polymarket_event_slug"]]
    if months:
        todo = [r for r in todo if r["kickoff_utc"].strftime("%Y-%m") in months]
    limiter = RateLimiter(0.12)
    log(f"polymarket fetch: {len(todo)} matches" + (f" in months {sorted(months)}" if months else ""))
    results = []
    t0 = time.time()
    with ThreadPoolExecutor(workers) as ex:
        futs = {ex.submit(fetch_poly_match, r, limiter): r for r in todo}
        for i, f in enumerate(as_completed(futs), 1):
            r = futs[f]
            try:
                s = f.result()
            except Exception as e:
                s = {"slug": r["polymarket_event_slug"], "complete": False, "errors": [repr(e)]}
            results.append(s)
            if not s["complete"]:
                log(f"polymarket incomplete {s['slug']}: {s['errors']}")
            if i % 20 == 0 or i == len(todo):
                log(f"polymarket progress {i}/{len(todo)} elapsed {time.time()-t0:.0f}s")
    return results

def build_poly_observations(rows):
    obs = []
    status = {}
    for r in rows:
        if not r["_poly"]:
            continue
        ko = int(r["kickoff_utc"].timestamp())
        lo, hi = ko - WIN_BEFORE_S, ko + WIN_AFTER_S
        have_trades = False
        cached_all = True
        n_tr = 0
        for outcome, info in r["_poly"].items():
            tp = CACHE / "polymarket" / "trades" / f"{info['condition_id']}.json"
            if tp.exists():
                trades = read_json(tp)["trades"]
                seen = set()
                for x in trades:
                    if not (lo <= x["timestamp"] < hi):
                        continue
                    key = x["transaction_hash"]
                    if key in seen:
                        continue
                    seen.add(key)
                    p = float(x["price"])
                    if x["outcome"] == "No":
                        p = 1.0 - p
                    elif x["outcome"] != "Yes":
                        continue
                    obs.append({
                        "match_id": r["match_id"], "venue": "polymarket", "observation_type": "trade",
                        "outcome": outcome, "contract_id": info["condition_id"],
                        "timestamp_utc": pd.to_datetime(x["timestamp"], unit="s", utc=True),
                        "timestamp_precision": "second", "yes_price": p, "size": float(x["size"]),
                        "yes_bid": np.nan, "yes_ask": np.nan,
                        "taker_side": f"{x['side']}:{x['outcome']}", "source_id": x["transaction_hash"],
                    })
                    n_tr += 1
                have_trades = have_trades or n_tr > 0
            else:
                cached_all = False
            pp = CACHE / "polymarket" / "prices" / f"{info['yes_token']}.json"
            if pp.exists():
                for x in read_json(pp)["data"]:
                    if not (lo <= x["timestamp"] < hi):
                        continue
                    obs.append({
                        "match_id": r["match_id"], "venue": "polymarket", "observation_type": "price_point",
                        "outcome": outcome, "contract_id": info["yes_token"],
                        "timestamp_utc": pd.to_datetime(x["timestamp"], unit="s", utc=True),
                        "timestamp_precision": f"second;bucket_{int(x.get('resolution_seconds') or 0)}s",
                        "yes_price": float(x["price"]), "size": np.nan,
                        "yes_bid": np.nan, "yes_ask": np.nan, "taker_side": None,
                        "source_id": f"{info['yes_token']}:{x['timestamp']}",
                    })
            else:
                cached_all = False
        status[r["match_id"]] = {"downloaded": cached_all, "trades": n_tr}
    df = pd.DataFrame(obs, columns=["match_id","venue","observation_type","outcome","contract_id","timestamp_utc",
                                    "timestamp_precision","yes_price","size","yes_bid","yes_ask","taker_side","source_id"])
    if len(df):
        df["timestamp_utc"] = pd.to_datetime(df["timestamp_utc"], utc=True).astype("datetime64[us, UTC]")
        df = df.sort_values(["match_id", "timestamp_utc", "observation_type", "outcome"], kind="stable").reset_index(drop=True)
    return df, status

# ---------------------------------------------------------------- joins
def joined_timeline(obs, events):
    parts = []
    ev = events[events.timestamp_utc.notna()].copy()
    for mid, o in obs.groupby("match_id", sort=False):
        e = ev[ev.match_id == mid].sort_values(["timestamp_utc", "event_seq"], kind="stable")
        state = e[["timestamp_utc", "event_id", "event_type", "period", "clock_display",
                   "score_home_after", "score_away_after"]].rename(columns={
            "timestamp_utc": "last_event_timestamp_utc", "event_id": "last_event_id",
            "event_type": "last_event_type", "period": "last_event_period", "clock_display": "last_event_clock",
            "score_home_after": "score_home_after_last_event", "score_away_after": "score_away_after_last_event"})
        state = state.drop_duplicates("last_event_timestamp_utc", keep="last")
        o = o.sort_values("timestamp_utc", kind="stable")
        if len(state):
            j = pd.merge_asof(o, state, left_on="timestamp_utc", right_on="last_event_timestamp_utc", direction="backward")
        else:
            j = o.copy()
            for c in state.columns:
                j[c] = None
        parts.append(j)
    if not parts:
        return pd.DataFrame()
    return pd.concat(parts, ignore_index=True)

SHOCK_TYPES_PREFIX = ("goal", "own-goal", "penalty---scored")
def is_shock(e):
    return bool(e.scoring_play) or e.event_type == "red-card" or bool(e.var_mentioned)

def event_windows(obs, events, venue):
    rows = []
    trades = obs[(obs.observation_type == "trade") & (obs.venue == venue)]
    groups = {k: g.sort_values("timestamp_utc", kind="stable") for k, g in trades.groupby(["match_id", "outcome"])}
    for _, e in events.iterrows():
        if pd.isna(e.timestamp_utc) or not is_shock(e):
            continue
        for outcome in ("home", "draw", "away"):
            t = groups.get((e.match_id, outcome))
            if t is None:
                t = trades.iloc[0:0]
            tt = t.timestamp_utc
            before = t[(tt >= e.timestamp_utc - pd.Timedelta(seconds=60)) & (tt < e.timestamp_utc)]
            after = t[(tt >= e.timestamp_utc + pd.Timedelta(seconds=15)) & (tt < e.timestamp_utc + pd.Timedelta(seconds=75))]
            prev = t[tt <= e.timestamp_utc]
            nxt = t[tt > e.timestamp_utc]
            rows.append({
                "match_id": e.match_id, "event_id": e.event_id, "event_timestamp_utc": e.timestamp_utc,
                "event_type": e.event_type, "clock_display": e.clock_display, "team": e.team,
                "scoring_play": bool(e.scoring_play), "var_mentioned": bool(e.var_mentioned),
                "score_home_after": e.score_home_after, "score_away_after": e.score_away_after,
                "venue": venue, "outcome": outcome,
                "before_n": len(before), "before_median": before.yes_price.median() if len(before) else np.nan,
                "after_n": len(after), "after_median": after.yes_price.median() if len(after) else np.nan,
                "previous_trade_timestamp_utc": prev.timestamp_utc.iloc[-1] if len(prev) else pd.NaT,
                "previous_trade_price": prev.yes_price.iloc[-1] if len(prev) else np.nan,
                "next_trade_timestamp_utc": nxt.timestamp_utc.iloc[0] if len(nxt) else pd.NaT,
                "next_trade_price": nxt.yes_price.iloc[0] if len(nxt) else np.nan,
            })
    return pd.DataFrame(rows)

# ---------------------------------------------------------------- main
def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--stages", default="discover,match,events,poly,build,validate")
    ap.add_argument("--poly-months", default=None, help="comma-separated YYYY-MM; default all matched months")
    ap.add_argument("--refresh-discovery", action="store_true")
    ap.add_argument("--workers", type=int, default=4)
    return ap.parse_args(argv)

def main(argv=None):
    args = parse_args(argv)
    stages = set(args.stages.split(","))
    t0 = time.time()
    if "discover" in stages:
        discover(args.refresh_discovery)
    rows, stats = match_fixtures("2026")
    prev_rows, prev_stats = match_fixtures("2025")
    log(f"match 2026/27: {json.dumps(stats)}")
    log(f"match 2025/26 coverage: {json.dumps(prev_stats)}")
    CACHE.joinpath("pipeline").mkdir(parents=True, exist_ok=True)
    if "events" in stages:
        fetch_summaries(rows)
    if "poly" in stages:
        months = set(args.poly_months.split(",")) if args.poly_months else None
        fetch_polymarket(rows, months, args.workers)
    if "build" in stages:
        build(rows, stats, prev_stats)
    if "validate" in stages:
        import validate_dataset
        validate_dataset.main([])
    log(f"done in {time.time()-t0:.0f}s")

def build(rows, stats, prev_stats):
    PUB.mkdir(parents=True, exist_ok=True)
    events, recon = build_events(rows)
    poly, pstatus = build_poly_observations(rows)
    m = pd.DataFrame(rows)
    m["has_polymarket_trades"] = [
        (pstatus.get(r["match_id"], {}).get("trades", 0) > 0) if pstatus.get(r["match_id"], {}).get("downloaded") else None
        for r in rows]
    m["has_polymarket_trades"] = m["has_polymarket_trades"].astype("boolean")
    m["has_kalshi_ticker"] = m["kalshi_event_ticker"].notna()
    m["polymarket_trades_downloaded"] = [bool(pstatus.get(r["match_id"], {}).get("downloaded")) for r in rows]
    contracts = []
    for r in rows:
        for o in ("home", "draw", "away"):
            p = r["_poly"].get(o, {})
            k = r["_kalshi"].get(o, {})
            contracts.append({
                "match_id": r["match_id"], "outcome": o,
                "polymarket_market_id": p.get("market_id"), "polymarket_condition_id": p.get("condition_id"),
                "polymarket_yes_token": p.get("yes_token"), "polymarket_no_token": p.get("no_token"),
                "polymarket_market_slug": p.get("slug"), "polymarket_yes_settlement": p.get("yes_settlement"),
                "kalshi_market_ticker": k.get("ticker"), "kalshi_result": k.get("result"),
            })
    cols = ["match_id","competition","season","kickoff_utc","home_team","away_team","home_score","away_score",
            "espn_event_id","polymarket_event_slug","polymarket_token_ids","kalshi_event_ticker","kalshi_market_tickers",
            "match_confidence","has_polymarket_trades","has_kalshi_ticker","polymarket_trades_downloaded","match_notes"]
    matches = m[cols].copy()
    matches["kickoff_utc"] = pd.to_datetime(matches["kickoff_utc"], utc=True).astype("datetime64[us, UTC]")
    matches["home_score"] = matches["home_score"].astype("Int64")
    matches["away_score"] = matches["away_score"].astype("Int64")
    matches = matches.sort_values(["kickoff_utc", "match_id"]).reset_index(drop=True)
    matches.to_parquet(PUB / "matches.parquet", index=False)
    pd.DataFrame(contracts).to_parquet(PUB / "contracts.parquet", index=False)
    ev_cols = ["match_id","event_id","timestamp_utc","timestamp_precision","feed_seen_utc","period","clock_seconds",
               "clock_display","event_type","team","scoring_play","var_mentioned","score_home_after","score_away_after",
               "text","event_seq"]
    events[ev_cols].to_parquet(PUB / "match_events.parquet", index=False)
    # partition polymarket observations by competition/season
    comp_of = dict(zip(matches.match_id, matches.competition))
    season_of = dict(zip(matches.match_id, matches.season))
    pdir = PUB / "polymarket_observations"
    if len(poly):
        poly = poly.assign(competition=poly.match_id.map(comp_of), season=poly.match_id.map(season_of))
        for (c, s), g in poly.groupby(["competition", "season"]):
            dd = pdir / f"competition={c}" / f"season={s}"
            dd.mkdir(parents=True, exist_ok=True)
            g.drop(columns=["competition", "season"]).to_parquet(dd / "part-0.parquet", index=False)
        poly.drop(columns=["competition", "season"]).to_parquet(PUB / "polymarket_observations.parquet", index=False)
    joined = joined_timeline(poly.drop(columns=["competition", "season"]) if len(poly) else poly, events)
    joined.to_parquet(PUB / "joined_timeline_public.parquet", index=False)
    ew = event_windows(poly, events, "polymarket")
    ew.to_parquet(PUB / "event_windows_public.parquet", index=False)
    recon.to_parquet(CACHE / "pipeline" / "score_recon.parquet", index=False)
    summary = {
        "matches": len(matches), "match_events": len(events),
        "polymarket_observations": len(poly),
        "polymarket_trades": int((poly.observation_type == "trade").sum()) if len(poly) else 0,
        "polymarket_price_points": int((poly.observation_type == "price_point").sum()) if len(poly) else 0,
        "polymarket_matches_downloaded": int(matches.polymarket_trades_downloaded.sum()),
        "joined_timeline_public": len(joined), "event_windows_public": len(ew),
        "match_stats_2026_27": stats, "coverage_2025_26": prev_stats,
    }
    (CACHE / "pipeline" / "build_summary.json").write_text(json.dumps(summary, indent=2, default=str))
    log("build summary " + json.dumps(summary, default=str))

if __name__ == "__main__":
    main()

"""Shared helpers for the Track B live soccer capture recorder."""
from __future__ import annotations

import json
import os
import re
import tempfile
import threading
import time
import unicodedata
from datetime import datetime, timezone
from difflib import SequenceMatcher
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
DEFAULT_OUT = HERE / "data"

KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
GAMMA = "https://gamma-api.polymarket.com"
CLOB = "https://clob.polymarket.com"
POLY_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
ESPN = "https://site.api.espn.com/apis/site/v2/sports/soccer"

USER_AGENT = "sport-markets-live-capture/0.1 (research)"

_local = threading.local()


def session() -> requests.Session:
    s = getattr(_local, "s", None)
    if s is None:
        s = requests.Session()
        s.headers["User-Agent"] = USER_AGENT
        _local.s = s
    return s


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso_utc(dt: datetime | None = None) -> str:
    dt = dt or utcnow()
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_utc(s) -> datetime | None:
    if s in (None, ""):
        return None
    if isinstance(s, datetime):
        return s if s.tzinfo else s.replace(tzinfo=timezone.utc)
    s = str(s)
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    # ESPN emits "2026-12-29T19:30Z" (no seconds)
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        m = re.match(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2})([+-]\d{2}:\d{2})$", s)
        if not m:
            return None
        dt = datetime.fromisoformat(m.group(1) + ":00" + m.group(2))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def ms_to_iso(ms) -> str | None:
    try:
        return iso_utc(datetime.fromtimestamp(int(ms) / 1000.0, tz=timezone.utc))
    except (TypeError, ValueError):
        return None


def get_json(url, params=None, retries=4, timeout=20):
    """GET JSON with small backoff. Returns (status, data, latency_ms, seen_utc)."""
    last_status, last_data = None, None
    for attempt in range(retries):
        t0 = time.monotonic()
        try:
            r = session().get(url, params=params, timeout=timeout)
            latency = (time.monotonic() - t0) * 1000.0
            seen = iso_utc()
            last_status = r.status_code
            if r.status_code == 200:
                try:
                    return 200, r.json(), latency, seen
                except ValueError:
                    last_data = r.text[:300]
            else:
                last_data = r.text[:300]
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(min(8.0, 0.5 * 2 ** attempt))
                continue
            return r.status_code, last_data, latency, seen
        except requests.RequestException as ex:
            last_status, last_data = None, repr(ex)
            time.sleep(min(8.0, 0.5 * 2 ** attempt))
    return last_status, last_data, None, iso_utc()


def write_json_atomic(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".tmp_", suffix=".json")
    with os.fdopen(fd, "w") as f:
        json.dump(obj, f, indent=2, default=str)
    os.replace(tmp, path)


# ------------------------------------------------------------------ names
STOP = {"fc", "afc", "cf", "sk", "fk", "sc", "ac", "as", "ssc", "club", "the", "de", "kv", "cs", "if", "bk", "cd", "ud", "sd", "calcio"}
ALIASES = {
    "athletic": "bilbao",
    "kairat almaty": "qairat",
    "paris saint germain": "psg",
}


def norm(s) -> str:
    s = unicodedata.normalize("NFKD", s or "")
    s = "".join(c for c in s if not unicodedata.combining(c)).lower()
    s = s.replace("ø", "o").replace("ß", "ss").replace("&", " and ")
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    out = " ".join(t for t in s.split() if t not in STOP)
    return ALIASES.get(out, out)


def sim(a, b) -> float:
    a, b = norm(a), norm(b)
    if not a or not b:
        return 0.0
    r = SequenceMatcher(None, a, b).ratio()
    ta, tb = set(a.split()), set(b.split())
    inter = len(ta & tb)
    j = inter / len(ta | tb)
    cont = inter / min(len(ta), len(tb))
    return max(r, j, 0.9 * cont if cont == 1 else 0.5 * cont)


def split_title(t, sep):
    t = t or ""
    if ":" in t:
        head, tail = t.split(":", 1)
        t = tail if " vs " in tail else head
    parts = t.split(sep)
    return (parts[0].strip(), parts[1].strip()) if len(parts) == 2 else (t, "")


def team_names(competitor) -> list[str]:
    tm = competitor.get("team", {})
    return [tm.get(k) for k in ("displayName", "shortDisplayName", "name", "location") if tm.get(k)]


MON = {m: i for i, m in enumerate(["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], 1)}


def kalshi_date(ticker: str) -> str | None:
    m = re.search(r"-(\d{2})([A-Z]{3})(\d{2})", ticker or "")
    if not m or m.group(2) not in MON:
        return None
    return f"20{m.group(1)}-{MON[m.group(2)]:02d}-{m.group(3)}"


def best_candidate(day: str, home_names, away_names, items, title_fn, date_fn):
    """Pick the market event matching an ESPN fixture (same logic as the v0.1 historical matcher)."""
    from datetime import date
    scored = []
    dd0 = date.fromisoformat(day)
    for it in items:
        dd = date_fn(it)
        if not dd:
            continue
        try:
            if abs((date.fromisoformat(dd[:10]) - dd0).days) > 1:
                continue
        except ValueError:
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


def to_float(x):
    if x in (None, ""):
        return None
    try:
        return float(str(x).replace("%", "").replace(",", ""))
    except ValueError:
        return None

#!/usr/bin/env python3
"""Fetch free ESPN summaries into a separate, resumable v0.2 cache."""
import argparse, gzip, json, sys, threading, time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
import requests

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
from paths import DEFAULT_CACHE, ROOT

CACHE = DEFAULT_CACHE
LEAGUES = {"epl": "eng.1", "ucl": "uefa.champions"}
local = threading.local()
lock = threading.Lock()
next_request = 0.0

def cache_path(eid):
    return CACHE / f"{eid}.json.gz"

def load_summary(eid):
    with gzip.open(cache_path(eid), "rt", encoding="utf-8") as f:
        return json.load(f)

def wait():
    global next_request
    with lock:
        now = time.monotonic()
        slot = max(now, next_request)
        next_request = slot + 0.2  # at most 5 requests/second
    if slot > now:
        time.sleep(slot - now)

def fetch(m, refresh=False):
    eid = str(m["espn_event_id"])
    p = cache_path(eid)
    if p.exists() and not refresh:
        try:
            load_summary(eid)
            return {"espn_event_id": eid, "status": "cached"}
        except Exception:
            pass
    if not hasattr(local, "s"):
        local.s = requests.Session()
        local.s.headers["User-Agent"] = "sport-markets-research/0.2"
    url = f"https://site.api.espn.com/apis/site/v2/sports/soccer/{LEAGUES[m['competition']]}/summary"
    error = None
    for attempt in range(6):
        wait()
        delay = min(30, 1.5 * 2 ** attempt)
        try:
            r = local.s.get(url, params={"event": eid}, timeout=45)
            if r.status_code == 200:
                d = r.json()
                actual = str((d.get("header") or {}).get("id"))
                if actual != eid:
                    raise ValueError(f"header id {actual} != requested {eid}")
                tmp = p.with_suffix(".tmp")
                with gzip.open(tmp, "wt", encoding="utf-8") as f:
                    json.dump(d, f, ensure_ascii=False)
                tmp.replace(p)
                return {"espn_event_id": eid, "status": "fetched",
                        "fetched_at_utc": datetime.now(timezone.utc).isoformat()}
            error = f"HTTP {r.status_code}"
            if r.status_code not in (429, 500, 502, 503, 504):
                break
            ra = r.headers.get("Retry-After", "")
            if ra.replace(".", "", 1).isdigit():
                delay = max(delay, float(ra))
        except (requests.RequestException, ValueError) as e:
            error = str(e)
        if attempt < 5:
            time.sleep(delay)
    return {"espn_event_id": eid, "status": "failed", "error": error}

def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--refresh", action="store_true", help="Redownload all ESPN summaries")
    ap.add_argument("--root", default=str(ROOT), help="repository root (default: parent of v0_2/)")
    ap.add_argument("--matches", default=None, help="matches.parquet (default: <root>/dataset_v0_1/public/matches.parquet)")
    ap.add_argument("--cache", default=None, help="ESPN summary cache directory (default: <root>/v0_2/espn_cache)")
    return ap.parse_args(argv)

def configure(args):
    global ROOT, CACHE
    ROOT = Path(args.root).resolve()
    CACHE = Path(args.cache).resolve() if args.cache else ROOT / "v0_2" / "espn_cache"
    matches = Path(args.matches).resolve() if args.matches else ROOT / "dataset_v0_1" / "public" / "matches.parquet"
    return matches

def main(argv=None):
    args = parse_args(argv)
    matches_path = configure(args)
    CACHE.mkdir(parents=True, exist_ok=True)
    matches = pd.read_parquet(matches_path).to_dict("records")
    results = []
    with ThreadPoolExecutor(max_workers=3) as ex:
        futures = [ex.submit(fetch, m, args.refresh) for m in matches]
        for i, f in enumerate(as_completed(futures), 1):
            results.append(f.result())
            if i % 50 == 0:
                print(f"{i}/{len(matches)}", flush=True)
    counts = pd.Series([r["status"] for r in results]).value_counts().to_dict()
    manifest = CACHE / "manifest.json"
    old = json.loads(manifest.read_text()) if manifest.exists() else {"results": []}
    prev = {r["espn_event_id"]: r for r in old["results"]}
    merged = [prev.get(r["espn_event_id"], r) if r["status"] == "cached" else r for r in results]
    manifest.write_text(json.dumps({"results": sorted(merged, key=lambda x: x["espn_event_id"])}, indent=2))
    print(counts, flush=True)
    for r in results:
        if r["status"] == "failed":
            print(r, flush=True)
    if counts.get("failed"):
        raise SystemExit(1)

if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Short live connectivity check for GitHub Actions runners.

Lists enabled-league fixtures for the next 3 days, then if any match is live
or kicks off within 48 hours, records one ESPN id for a short duration and
prints Polymarket / Kalshi / ESPN row counts. Does not upload anything.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from datetime import timedelta
from pathlib import Path

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))

from lc_common import parse_utc, utcnow  # noqa: E402

RECORDER = HERE / "recorder.py"


def _run(args: list[str]) -> subprocess.CompletedProcess:
    print("+", " ".join(args), flush=True)
    return subprocess.run(args, cwd=ROOT, text=True, capture_output=False)


def _row_count(path: Path) -> int:
    if not path.is_file():
        return 0
    return pq.read_table(path).num_rows


def _pick_fixture(fixtures: list[dict], horizon_hours: float) -> dict | None:
    now = utcnow()
    horizon = now + timedelta(hours=horizon_hours)
    live, upcoming = [], []
    for f in fixtures:
        ko = parse_utc(f.get("kickoff_utc"))
        state = f.get("status_state")
        if state == "in":
            live.append(f)
        elif state != "post" and ko is not None and now - timedelta(hours=6) <= ko <= horizon:
            upcoming.append(f)
    pool = live or upcoming
    if not pool:
        return None

    def score(f):
        has_poly = 1 if f.get("polymarket") else 0
        has_kalshi = 1 if f.get("kalshi") else 0
        live_rank = 0 if f.get("status_state") == "in" else 1
        ko = parse_utc(f.get("kickoff_utc"))
        ko_key = ko.timestamp() if ko else 0
        return (-has_poly - has_kalshi, live_rank, ko_key)

    pool.sort(key=score)
    return pool[0]


def _find_match_dir(out_root: Path, espn_id: str) -> Path | None:
    if not out_root.is_dir():
        return None
    matches = sorted(out_root.glob(f"*/*_{espn_id}_*"))
    return matches[-1] if matches else None


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--leagues", default="enabled")
    p.add_argument("--days", type=float, default=3.0)
    p.add_argument("--duration", type=float, default=25.0)
    p.add_argument("--horizon-hours", type=float, default=48.0)
    p.add_argument("--out", default=str(HERE / "data"))
    p.add_argument("--json", default=str(HERE / "smoke_fixtures.json"))
    args = p.parse_args(argv)

    list_cmd = [
        sys.executable, str(RECORDER), "--leagues", args.leagues,
        "list", "--days", str(args.days), "--json", args.json,
    ]
    listed = _run(list_cmd)
    if listed.returncode != 0:
        print("recorder.py list failed; ESPN/Polymarket/Kalshi discovery is unreachable from this runner",
              file=sys.stderr)
        return listed.returncode or 1

    fixtures = json.loads(Path(args.json).read_text()) if Path(args.json).is_file() else []
    print(f"discovered {len(fixtures)} fixture(s) in the next {args.days:g} day(s)")
    chosen = _pick_fixture(fixtures, args.horizon_hours)
    if chosen is None:
        print(
            f"no enabled-league match is live or kicking off within {args.horizon_hours:g} hours; "
            "skipping record smoke test"
        )
        return 0

    espn_id = str(chosen["espn_event_id"])
    print(
        f"recording espn_id={espn_id} {chosen.get('league')} "
        f"{chosen.get('home_team')} vs {chosen.get('away_team')} "
        f"status={chosen.get('status_state')} kickoff={chosen.get('kickoff_utc')} "
        f"for {args.duration:g}s"
    )
    rec_cmd = [
        sys.executable, str(RECORDER), "--leagues", args.leagues, "--out", args.out,
        "record", "--espn-id", espn_id, "--duration", str(args.duration),
    ]
    recorded = _run(rec_cmd)
    if recorded.returncode != 0:
        print("recorder.py record failed", file=sys.stderr)
        return recorded.returncode or 1

    match_dir = _find_match_dir(Path(args.out), espn_id)
    if match_dir is None:
        print(f"no capture directory found for espn_id={espn_id} under {args.out}", file=sys.stderr)
        return 1

    poly_n = _row_count(match_dir / "public" / "polymarket_orderbook.parquet")
    espn_n = _row_count(match_dir / "public" / "espn_live_stats.parquet")
    kalshi_n = _row_count(match_dir / "local_kalshi" / "kalshi_orderbook.parquet")
    print(f"row counts for {match_dir}:")
    print(f"  Polymarket: {poly_n}")
    print(f"  Kalshi:     {kalshi_n}")
    print(f"  ESPN:       {espn_n}")

    manifest = {}
    man_path = match_dir / "manifest.json"
    if man_path.is_file():
        manifest = json.loads(man_path.read_text())
        stats = manifest.get("stats") or {}
        print("capture stats:", json.dumps(stats, sort_keys=True))
        if manifest.get("errors"):
            print("capture errors:", json.dumps(manifest.get("errors")))

    resolved_poly = bool(manifest.get("polymarket") or chosen.get("polymarket"))
    resolved_kalshi = bool(manifest.get("kalshi") or chosen.get("kalshi"))
    failures = []
    if espn_n <= 0:
        failures.append("ESPN produced 0 rows (possible geoblock or HTTP 403/451)")
    if resolved_poly and poly_n <= 0:
        failures.append("Polymarket produced 0 rows despite resolved tokens (possible geoblock or HTTP 403/451)")
    if resolved_kalshi and kalshi_n <= 0:
        failures.append("Kalshi produced 0 rows despite resolved tickers (possible geoblock or HTTP 403/451)")
    if not resolved_poly:
        print("note: Polymarket tokens were not resolved for this fixture")
    if not resolved_kalshi:
        print("note: Kalshi tickers were not resolved for this fixture")
    if failures:
        for msg in failures:
            print("CONNECTIVITY FAILURE:", msg, file=sys.stderr)
        return 1
    print("live connectivity smoke test passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

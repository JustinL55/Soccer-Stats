#!/usr/bin/env python3
"""Build final team box scores and lineups from ESPN summaries."""
import argparse, json, math, sys
from pathlib import Path
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
import fetch_espn
from fetch_espn import load_summary
from paths import DEFAULT_V2, ROOT

OUT = DEFAULT_V2
MAP = {
    "possessionPct": "possession_pct",
    "totalShots": "shots",
    "shotsOnTarget": "shots_on_target",
    "wonCorners": "corners",
    "foulsCommitted": "fouls",
    "yellowCards": "yellow_cards",
    "redCards": "red_cards",
    "saves": "saves",
    "offsides": "offsides",
    "totalPasses": "total_passes",
    "accuratePasses": "accurate_passes",
    "blockedShots": "blocked_shots",
    "penaltyKickGoals": "penalty_kick_goals",
    "penaltyKickShots": "penalty_kick_shots",
    "totalCrosses": "total_crosses",
    "accurateCrosses": "accurate_crosses",
    "totalLongBalls": "total_long_balls",
    "accurateLongBalls": "accurate_long_balls",
    "totalTackles": "total_tackles",
    "effectiveTackles": "effective_tackles",
    "interceptions": "interceptions",
    "totalClearance": "total_clearances",
    "effectiveClearance": "effective_clearances",
}

def number(v):
    if v is None or isinstance(v, bool):
        return None
    try:
        x = float(str(v).strip().rstrip("%"))
        return x if math.isfinite(x) else None
    except (ValueError, TypeError):
        return None

def text(v):
    return None if v is None or str(v).strip() == "" else str(v)

def index_side(items, side, team_id):
    found = []
    for x in items or []:
        tid = str((x.get("team") or {}).get("id", ""))
        if tid == team_id:
            if x.get("homeAway") not in (None, side):
                raise ValueError(f"Side mismatch for team {team_id}")
            found.append(x)
    if len(found) > 1:
        raise ValueError(f"Multiple entries for {side}/{team_id}")
    return found[0] if found else {}

def write_table(rows, schema, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=pa.schema(schema))
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="zstd")
    tmp.replace(path)

def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--root", default=str(ROOT), help="repository root (default: parent of v0_2/)")
    ap.add_argument("--matches", default=None, help="matches.parquet (default: <root>/dataset_v0_1/public/matches.parquet)")
    ap.add_argument("--cache", default=None, help="ESPN summary cache directory (default: <root>/v0_2/espn_cache)")
    ap.add_argument("--out", default=None, help="v0.2 output directory (default: <root>/dataset_v0_2)")
    return ap.parse_args(argv)

def main(argv=None):
    global ROOT, OUT
    args = parse_args(argv)
    ROOT = Path(args.root).resolve()
    fetch_espn.ROOT = ROOT
    fetch_espn.CACHE = Path(args.cache).resolve() if args.cache else ROOT / "v0_2" / "espn_cache"
    OUT = Path(args.out).resolve() if args.out else ROOT / "dataset_v0_2"
    matches_path = Path(args.matches).resolve() if args.matches else ROOT / "dataset_v0_1" / "public" / "matches.parquet"
    matches = pd.read_parquet(matches_path)
    stats, lineups = [], []
    seen_raw = set()
    for m in matches.to_dict("records"):
        d = load_summary(m["espn_event_id"])
        header = d["header"]
        if str(header["id"]) != str(m["espn_event_id"]):
            raise ValueError("ESPN event mismatch")
        competitors = header["competitions"][0]["competitors"]
        for side in ("home", "away"):
            cs = [c for c in competitors if c.get("homeAway") == side]
            if len(cs) != 1:
                raise ValueError(f"Missing {side} competitor: {m['match_id']}")
            c = cs[0]
            team = m[f"{side}_team"]
            et = c.get("team") or {}
            tid = str(et.get("id") or c["id"])
            if et.get("displayName") != team:
                raise ValueError(f"Team mismatch {m['match_id']} {side}: {et.get('displayName')} != {team}")
            box = index_side((d.get("boxscore") or {}).get("teams"), side, tid)
            roster = index_side(d.get("rosters"), side, tid)
            raw = {}
            for s in box.get("statistics") or []:
                seen_raw.add(s.get("name"))
                v = s.get("value")
                raw[s.get("name")] = number(v if v is not None else s.get("displayValue"))
            formation = text(roster.get("formation"))
            row = {
                "match_id": m["match_id"], "side": side, "team": team,
                "espn_team_id": tid, "competition": m["competition"],
            }
            for k, dest in MAP.items():
                v = raw.get(k)
                row[dest] = v if dest == "possession_pct" or v is None else int(v)
            tp, ap = row["total_passes"], row["accurate_passes"]
            if tp and ap is not None:
                row["pass_accuracy_pct"] = round(100.0 * ap / tp, 4)
            elif raw.get("passPct") is not None and tp != 0:
                row["pass_accuracy_pct"] = round(100.0 * raw["passPct"], 4)
            else:
                row["pass_accuracy_pct"] = None
            row["espn_pass_pct_rounded"] = raw.get("passPct")
            xg = raw.get("expectedGoals", raw.get("xG"))
            row["expected_goals"] = xg
            row["formation"] = formation
            stats.append(row)
            for p in roster.get("roster") or []:
                a = p.get("athlete") or {}
                pos = p.get("position") or {}
                jersey = p.get("jersey")
                if jersey is None or str(jersey).strip() == "":
                    jersey = a.get("jersey")
                lineups.append({
                    "match_id": m["match_id"], "side": side, "team": team,
                    "player_id": text(a.get("id")),
                    "player_name": text(a.get("displayName") or a.get("fullName")),
                    "position": text(pos.get("abbreviation") or pos.get("name")),
                    "position_name": text(pos.get("displayName") or pos.get("name")),
                    "starter": p.get("starter"),
                    "jersey": text(jersey),
                    "formation": formation,
                    "formation_place": text(p.get("formationPlace")),
                    # These describe the completed match, not pre-match knowledge.
                    "final_subbed_in": p.get("subbedIn"),
                    "final_subbed_out": p.get("subbedOut"),
                })
    ss = pa.string()
    stat_schema = [(k, ss) for k in ["match_id", "side", "team", "espn_team_id", "competition"]]
    stat_schema += [(v, pa.float64() if v == "possession_pct" else pa.int64()) for v in MAP.values()]
    stat_schema += [("pass_accuracy_pct", pa.float64()), ("espn_pass_pct_rounded", pa.float64()),
                    ("expected_goals", pa.float64()), ("formation", ss)]
    lineup_schema = [
        ("match_id", ss), ("side", ss), ("team", ss), ("player_id", ss),
        ("player_name", ss), ("position", ss), ("position_name", ss),
        ("starter", pa.bool_()), ("jersey", ss), ("formation", ss),
        ("formation_place", ss), ("final_subbed_in", pa.bool_()),
        ("final_subbed_out", pa.bool_()),
    ]
    write_table(stats, stat_schema, OUT / "public/match_stats.parquet")
    write_table(lineups, lineup_schema, OUT / "public/lineups.parquet")
    print(json.dumps({"match_stats": len(stats), "lineups": len(lineups),
                      "espn_stat_names": sorted(x for x in seen_raw if x)}, indent=2))

if __name__ == "__main__":
    main()

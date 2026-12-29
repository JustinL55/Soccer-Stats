#!/usr/bin/env python3
"""Independent validation of the v0.2 enrichment. Exits nonzero on failure."""
import argparse, hashlib, json, re, sys, time
from pathlib import Path
import duckdb
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
from paths import DEFAULT_V1, DEFAULT_V2, ROOT

V1 = DEFAULT_V1
V2 = DEFAULT_V2
REPORT = V2 / "validation_report.json"

checks = []
def check(name, passed, details=None):
    checks.append({"name": name, "passed": bool(passed), **({"details": details} if details is not None else {})})
    print(("PASS " if passed else "FAIL ") + name + (f": {details}" if details is not None and not passed else ""), flush=True)

def scalar(con, sql):
    return int(con.execute(sql).fetchone()[0])

def records(con, sql):
    return json.loads(con.execute(sql).fetchdf().to_json(orient="records", date_format="iso"))

def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--root", default=str(ROOT), help="repository root (default: parent of v0_2/)")
    ap.add_argument("--v1", default=None, help="v0.1 dataset directory (default: <root>/dataset_v0_1)")
    ap.add_argument("--v2", default=None, help="v0.2 dataset directory (default: <root>/dataset_v0_2)")
    ap.add_argument("--report", default=None, help="validation report path (default: <v2>/validation_report.json)")
    return ap.parse_args(argv)

def main(argv=None):
    global ROOT, V1, V2, REPORT
    args = parse_args(argv)
    ROOT = Path(args.root).resolve()
    V1 = Path(args.v1).resolve() if args.v1 else ROOT / "dataset_v0_1"
    V2 = Path(args.v2).resolve() if args.v2 else ROOT / "dataset_v0_2"
    REPORT = Path(args.report).resolve() if args.report else V2 / "validation_report.json"
    started = time.time()
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute("SET memory_limit='5GB'")
    con.execute("SET threads=6")
    for name, path in {
        "m": V1 / "public/matches.parquet",
        "e": V1 / "public/match_events.parquet",
        "s": V2 / "public/match_stats.parquet",
        "l": V2 / "public/lineups.parquet",
    }.items():
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{path}')")

    expected = scalar(con, "SELECT count(*) FROM m")
    check("v0.1 contains 278 unique matches", expected == 278 and scalar(con, "SELECT count(DISTINCT match_id) FROM m") == 278)
    coverage, missing = {}, {}
    teams = """
      SELECT match_id, 'home' AS side, home_team AS team FROM m
      UNION ALL SELECT match_id, 'away', away_team FROM m
    """
    con.execute(f"CREATE VIEW teams AS {teams}")
    for table, label in [("s", "match_stats"), ("l", "lineups")]:
        df = pd.read_parquet(V2 / f"public/{label}.parquet")
        covered = len(set(df.match_id) & set(pd.read_parquet(V1 / "public/matches.parquet").match_id))
        missing_teams = records(con, f"""
          SELECT t.* FROM teams t ANTI JOIN {table} x USING(match_id, side)
        """)
        bad_teams = scalar(con, f"""
          SELECT count(*) FROM {table} x LEFT JOIN teams t USING(match_id, side)
          WHERE t.match_id IS NULL OR t.team IS DISTINCT FROM x.team
        """)
        coverage[label] = {
            "matches": covered, "expected_matches": expected, "rows": len(df),
            "team_slots": int(len(df[["match_id", "side"]].drop_duplicates())),
            "missing_team_slots": missing_teams,
            "by_competition": {
                str(k): int(v) for k, v in df.merge(
                    pd.read_parquet(V1 / "public/matches.parquet")[["match_id", "competition"]].rename(
                        columns={"competition": "comp"}), on="match_id").groupby("comp").match_id.nunique().items()
            },
        }
        check(f"{label}: 278/278 matches and both teams", covered == 278 and not missing_teams and bad_teams == 0)
        missing[label] = {}
        for col in df.columns:
            null = df[col].isna()
            if pd.api.types.is_string_dtype(df[col]) or df[col].dtype == object:
                null |= df[col].astype("string").str.strip().eq("").fillna(False)
            count = int(null.sum())
            missing[label][col] = {"missing": count, "rows": len(df)}
            if count:
                missing[label][col]["affected_matches"] = int(df.loc[null, "match_id"].nunique())
                missing[label][col]["example_match_ids"] = list(dict.fromkeys(df.loc[null, "match_id"]))[:5]

        key = "match_id, side" + (", player_id" if table == "l" else "")
        dup = scalar(con, f"SELECT count(*) FROM (SELECT {key} FROM {table} GROUP BY ALL HAVING count(*) > 1)")
        check(f"{label}: unique keys", dup == 0, {"duplicates": dup})

    starters = scalar(con, """
      SELECT count(*) FROM (
        SELECT t.match_id, t.side, count(*) FILTER (WHERE l.starter) AS n
        FROM teams t LEFT JOIN l USING(match_id, side)
        GROUP BY t.match_id,t.side HAVING n <> 11
      )
    """)
    check("lineups: exactly 11 starters for every team", starters == 0, {"bad_team_slots": starters})
    required_missing = {c: v["missing"] for c, v in missing["match_stats"].items()
                        if c != "expected_goals" and v["missing"]}
    check("match_stats: all ESPN-provided box-score fields and formations present", not required_missing, required_missing or None)
    required_lineup = ["match_id", "side", "team", "player_name", "starter", "formation"]
    check("lineups: required identifiers and roles present",
          all(missing["lineups"][c]["missing"] == 0 for c in required_lineup))
    missing["lineups"]["position"]["missing_by_role"] = records(con, """
       SELECT starter, count(*) AS n FROM l WHERE position IS NULL GROUP BY starter
    """)
    possession = scalar(con, """
      SELECT count(*) FROM (
        SELECT match_id, sum(possession_pct) p FROM s GROUP BY match_id
        HAVING abs(p-100) > 1.0
      )""")
    check("match_stats: possession sums to approximately 100%", possession == 0, {"bad_matches": possession})

    # Independently construct cumulative states in SQL, sorted by actual timestamp.
    con.execute("""
    CREATE TABLE ev AS
    SELECT e.*, CASE WHEN e.team=m.home_team THEN 'home'
                     WHEN e.team=m.away_team THEN 'away' END AS side
    FROM e JOIN m USING(match_id)
    WHERE e.timestamp_utc IS NOT NULL
    """)
    check("events: every scoring, card, and substitution event belongs to a match team",
          scalar(con, """SELECT count(*) FROM ev WHERE side IS NULL AND
          (scoring_play OR event_type IN ('red-card','yellow-card','substitution'))""") == 0)
    check("events: no undated scoring, card, or substitution events",
          scalar(con, """SELECT count(*) FROM e WHERE timestamp_utc IS NULL AND
          (scoring_play OR event_type IN ('red-card','yellow-card','substitution'))""") == 0)

    # Identify red cards issued to players who had already left the pitch.
    events = con.execute("SELECT * FROM ev ORDER BY match_id, timestamp_utc, event_seq").fetchdf()
    incidents = []
    departed = set()
    for x in events.itertuples(index=False):
        msg = x.text if isinstance(x.text, str) else ""
        if x.event_type == "substitution":
            hit = re.search(r" replaces (.+?)\.?$", msg)
            if hit:
                departed.add((x.match_id, x.side, hit.group(1)))
        elif x.event_type == "red-card":
            hit = re.match(r"^(?:Second yellow card to )?(.+?) \(", msg)
            if hit:
                key = (x.match_id, x.side, hit.group(1))
                if key in departed:
                    incidents.append({"match_id": x.match_id, "event_id": x.event_id,
                                      "side": x.side, "text": msg})
                departed.add(key)
    con.execute("CREATE TABLE off_reds(match_id VARCHAR, event_id VARCHAR)")
    if incidents:
        con.executemany("INSERT INTO off_reds VALUES (?,?)", [(i["match_id"], i["event_id"]) for i in incidents])

    increments = {
        "score_home": "scoring_play AND side='home'",
        "score_away": "scoring_play AND side='away'",
        "red_cards_home": "event_type='red-card' AND side='home'",
        "red_cards_away": "event_type='red-card' AND side='away'",
        "yellow_cards_home": "event_type='yellow-card' AND side='home'",
        "yellow_cards_away": "event_type='yellow-card' AND side='away'",
        "subs_home": "event_type='substitution' AND side='home'",
        "subs_away": "event_type='substitution' AND side='away'",
        "dismissed_home": "event_type='red-card' AND side='home' AND o.event_id IS NULL",
        "dismissed_away": "event_type='red-card' AND side='away' AND o.event_id IS NULL",
    }
    sums = ",\n".join(
        f"(sum(CASE WHEN {expr} THEN 1 ELSE 0 END))::INTEGER AS {name}"
        for name, expr in increments.items())
    counts = list(increments)
    cumulative = ",\n".join(
        f"sum({name}) OVER (PARTITION BY match_id ORDER BY ts ROWS UNBOUNDED PRECEDING) AS {name}"
        for name in counts)
    con.execute(f"""
    CREATE TABLE states AS
    WITH grouped AS (
      SELECT ev.match_id, ev.timestamp_utc AS ts, count(*) AS n,
      {sums}
      FROM ev LEFT JOIN off_reds o USING(match_id,event_id)
      GROUP BY ev.match_id,ev.timestamp_utc
    )
    SELECT match_id, ts,
      sum(n) OVER (PARTITION BY match_id ORDER BY ts ROWS UNBOUNDED PRECEDING) AS event_count,
      {cumulative}
    FROM grouped
    """)

    # Derive period boundaries directly, independently of the builder's state machine.
    con.execute("""
    CREATE TABLE bounds AS
    SELECT m.match_id,
      min(ev.timestamp_utc) FILTER (WHERE event_type='kickoff') AS kickoff,
      min(ev.timestamp_utc) FILTER (WHERE event_type='halftime') AS halftime,
      min(ev.timestamp_utc) FILTER (WHERE event_type='start-2nd-half') AS second_start,
      min(ev.timestamp_utc) FILTER (WHERE event_type='end-regular-time') AS full_time,
      min(ev.timestamp_utc) FILTER (WHERE event_type<>'kickoff' AND period=1) AS first_other,
      min(ev.timestamp_utc) FILTER (
        WHERE period=2 AND event_type NOT IN ('start-2nd-half','end-regular-time')
        AND NOT (event_type='substitution' AND clock_seconds=2700)) AS second_other
    FROM m LEFT JOIN ev USING(match_id) GROUP BY m.match_id
    """)
    # Fallback boundaries are meaningful only when the corresponding boundary is missing.
    con.execute("""
    CREATE TABLE starts AS
    SELECT b.*,
      coalesce(kickoff, first_other) AS p1,
      coalesce(second_start, second_other) AS p2
    FROM bounds b
    """)
    # Times when an already-observed event first indicates stoppage, for missing starts only.
    con.execute("""
    CREATE TABLE stop_signals AS
    SELECT match_id,
      min(timestamp_utc) FILTER (WHERE period=1 AND clock_display LIKE '%+%') AS stop1,
      min(timestamp_utc) FILTER (WHERE period=2 AND clock_display LIKE '%+%') AS stop2
    FROM ev WHERE event_type NOT IN ('halftime','end-regular-time')
    GROUP BY match_id
    """)

    final_bad = scalar(con, """
      WITH last_state AS (
        SELECT * FROM states QUALIFY row_number() OVER(PARTITION BY match_id ORDER BY ts DESC)=1
      )
      SELECT count(*) FROM m LEFT JOIN last_state x USING(match_id)
      WHERE x.score_home IS DISTINCT FROM m.home_score OR x.score_away IS DISTINCT FROM m.away_score
    """)
    check("events: final reconstructed scores equal all 278 match results", final_bad == 0, {"bad_matches": final_bad})

    timeline_reports = {}
    for label, rel in [
        ("joined_timeline_public", "public/joined_timeline_public.parquet"),
        ("joined_timeline_with_kalshi", "local_kalshi/joined_timeline_with_kalshi.parquet"),
    ]:
        old_path, new_path = V1 / rel, V2 / rel
        old, new = pq.ParquetFile(old_path), pq.ParquetFile(new_path)
        old_n, new_n = old.metadata.num_rows, new.metadata.num_rows
        check(f"{label}: row count preserved", old_n == new_n, {"v0.1": old_n, "v0.2": new_n})
        cols = old.schema_arrow.names
        schema_ok = all(
            c in new.schema_arrow.names and old.schema_arrow.field(c).type == new.schema_arrow.field(c).type
            for c in cols)
        required = [
            "score_home","score_away","score_diff","red_cards_home","red_cards_away","man_advantage",
            "yellow_cards_home","yellow_cards_away","subs_home","subs_away",
            "elapsed_seconds_since_kickoff","current_period","in_stoppage_time",
            "state_last_event_timestamp_utc","state_event_count"]
        check(f"{label}: original and required new columns present",
              schema_ok and set(required).issubset(new.schema_arrow.names))
        equal = schema_ok and old_n == new_n
        if equal:
            # Equal batch sizes make an ordered, exact comparison possible.
            a = old.iter_batches(batch_size=200_000, columns=cols)
            b = new.iter_batches(batch_size=200_000, columns=cols)
            for aa, bb in zip(a, b):
                if not aa.equals(bb):
                    equal = False
                    break
        check(f"{label}: all original columns, values, and row order unchanged", equal)

        con.execute(f"CREATE OR REPLACE TEMP VIEW t AS SELECT * FROM read_parquet('{new_path}')")
        # Validate in row batches to keep memory bounded.
        con.execute("CREATE OR REPLACE TEMP VIEW tb AS SELECT *, file_row_number FROM read_parquet(?, file_row_number=true)".replace("?", "'" + str(new_path) + "'"))
        violations = {
            "future_event_timestamp": 0,
            "last_event_timestamp_mismatch": 0,
            "event_count_mismatch": 0,
            "running_state_mismatch": 0,
            "derived_state_mismatch": 0,
            "time_or_period_mismatch": 0,
        }
        checked = 0
        step = 1_000_000
        count_cols = ["score_home","score_away","red_cards_home","red_cards_away",
                      "yellow_cards_home","yellow_cards_away","subs_home","subs_away"]
        state_mismatch = " OR ".join(f"base.{c} IS DISTINCT FROM coalesce(x.{c},0)" for c in count_cols)
        for lo in range(0, new_n, step):
            q = f"""
            WITH base AS (
              SELECT match_id,timestamp_utc,{','.join(required)}
              FROM tb WHERE file_row_number >= {lo} AND file_row_number < {lo+step}
            ),
            joined AS (
              SELECT base.*, x.ts AS x_ts, x.event_count AS x_count,
                ({state_mismatch}) AS bad_state,
                coalesce(x.dismissed_home,0) AS dismissed_home,
                coalesce(x.dismissed_away,0) AS dismissed_away,
                b.kickoff,b.halftime,b.second_start,b.full_time,b.p1,b.p2,
                ss.stop1,ss.stop2
              FROM base
              ASOF LEFT JOIN states x
                ON base.match_id=x.match_id AND base.timestamp_utc >= x.ts
              JOIN starts b ON base.match_id=b.match_id
              LEFT JOIN stop_signals ss ON base.match_id=ss.match_id
            ),
            phased AS (
              SELECT *, CASE
                WHEN full_time IS NOT NULL AND timestamp_utc >= full_time THEN 'full_time'
                WHEN p2 IS NOT NULL AND timestamp_utc >= p2 AND timestamp_utc >= halftime THEN 'second_half'
                WHEN halftime IS NOT NULL AND timestamp_utc >= halftime THEN 'halftime'
                WHEN p1 IS NOT NULL AND timestamp_utc >= p1 THEN 'first_half'
                ELSE 'pre_match' END AS expected_period
              FROM joined
            ),
            expected AS (
              SELECT *,
                CASE WHEN kickoff IS NOT NULL AND timestamp_utc >= kickoff
                  THEN floor((epoch_us(timestamp_utc)-epoch_us(kickoff))/1000000.0)::INTEGER
                  END AS expected_elapsed,
                CASE
                  WHEN expected_period='first_half' AND kickoff IS NOT NULL
                    THEN epoch_us(timestamp_utc)-epoch_us(kickoff) >= 2700000000
                  WHEN expected_period='second_half' AND second_start IS NOT NULL
                    THEN epoch_us(timestamp_utc)-epoch_us(second_start) >= 2700000000
                  WHEN expected_period='first_half'
                    THEN CASE WHEN stop1 IS NOT NULL AND timestamp_utc>=stop1 THEN true ELSE NULL END
                  WHEN expected_period='second_half'
                    THEN CASE WHEN stop2 IS NOT NULL AND timestamp_utc>=stop2 THEN true ELSE NULL END
                  ELSE false END AS expected_stoppage
              FROM phased
            )
            SELECT count(*),
              count(*) FILTER (WHERE state_last_event_timestamp_utc > timestamp_utc),
              count(*) FILTER (WHERE state_last_event_timestamp_utc IS DISTINCT FROM x_ts),
              count(*) FILTER (WHERE state_event_count IS DISTINCT FROM coalesce(x_count,0)),
              count(*) FILTER (WHERE bad_state),
              count(*) FILTER (WHERE score_diff IS DISTINCT FROM score_home-score_away
                                OR man_advantage IS DISTINCT FROM dismissed_away-dismissed_home),
              count(*) FILTER (WHERE current_period IS DISTINCT FROM expected_period
                                OR elapsed_seconds_since_kickoff IS DISTINCT FROM expected_elapsed
                                OR in_stoppage_time IS DISTINCT FROM expected_stoppage)
            FROM expected
            """
            row = con.execute(q).fetchone()
            checked += int(row[0])
            for k, v in zip(violations, row[1:]):
                violations[k] += int(v)

        check(f"{label}: every row independently checked", checked == new_n, {"checked": checked})
        lookahead = (violations["future_event_timestamp"] + violations["last_event_timestamp_mismatch"]
                     + violations["event_count_mismatch"] + violations["running_state_mismatch"])
        check(f"{label}: zero lookahead and exact causal running state", lookahead == 0, violations)
        check(f"{label}: derived counts, periods, elapsed time, and stoppage correct",
              violations["derived_state_mismatch"] == 0 and violations["time_or_period_mismatch"] == 0, violations)
        per_match_bad = scalar(con, f"""
          WITH a AS (SELECT match_id,count(*) n FROM read_parquet('{old_path}') GROUP BY 1),
               b AS (SELECT match_id,count(*) n FROM t GROUP BY 1)
          SELECT count(*) FROM a FULL JOIN b USING(match_id)
          WHERE a.n IS DISTINCT FROM b.n OR coalesce(a.match_id,b.match_id) NOT IN (SELECT match_id FROM m)
        """)
        check(f"{label}: per-match row counts preserved", per_match_bad == 0)
        leaked_final = set(new.schema_arrow.names) & {
            "formation","possession_pct","shots","home_score","away_score","final_subbed_in","final_subbed_out"}
        check(f"{label}: no final box-score or lineup columns attached", not leaked_final)
        if label == "joined_timeline_public":
            bad_venue = scalar(con, "SELECT count(*) FROM t WHERE venue IS DISTINCT FROM 'polymarket'")
            check("public timeline contains only Polymarket observations", bad_venue == 0)
        timeline_reports[label] = {
            "v0_1_rows": old_n, "v0_2_rows": new_n, "checked_rows": checked,
            "violations": violations,
            "null_counts": records(con, """
                SELECT count(*) FILTER(WHERE elapsed_seconds_since_kickoff IS NULL) AS elapsed_seconds_since_kickoff,
                       count(*) FILTER(WHERE in_stoppage_time IS NULL) AS in_stoppage_time
                FROM t""")[0],
        }

    # Boundary tests: feed synthetic observations to the builder around every event.
    # This checks equality and one-microsecond-before behavior beyond observed trade times.
    sys.path.insert(0, str(HERE))
    import pyarrow as pa
    from build_timelines import prepare, enrich
    matches = pd.read_parquet(V1 / "public/matches.parquet")
    all_e = pd.read_parquet(V1 / "public/match_events.parquet")
    groups = {k: g for k, g in all_e.groupby("match_id")}
    boundary_checked = 0
    boundary_bad = 0
    state_df = con.execute("SELECT * FROM states ORDER BY match_id, ts").df()
    state_groups = {k: g for k, g in state_df.groupby("match_id")}
    for m in matches.itertuples(index=False):
        g = state_groups[m.match_id]
        et = pd.DatetimeIndex(g.ts).as_unit("us").asi8
        probes = np.column_stack([et - 1, et, et + 1]).reshape(-1)
        table = pa.table({
            "match_id": pa.array([m.match_id] * len(probes)),
            "timestamp_utc": pa.array(probes, type=pa.timestamp("us", tz="UTC")),
        })
        out = enrich(table, {m.match_id: prepare(m, groups[m.match_id])})
        actual = out["state_event_count"].to_numpy()
        ec = g.event_count.to_numpy()
        expected_counts = np.column_stack([np.r_[0, ec[:-1]], ec, ec]).reshape(-1)
        boundary_bad += int(np.count_nonzero(actual != expected_counts))
        for c in ["score_home","score_away","red_cards_home","red_cards_away",
                  "yellow_cards_home","yellow_cards_away","subs_home","subs_away"]:
            v = g[c].to_numpy()
            exp = np.column_stack([np.r_[0, v[:-1]], v, v]).reshape(-1)
            boundary_bad += int(np.count_nonzero(out[c].to_numpy() != exp))
        boundary_checked += len(probes)
    check("boundary tests before, at, and after every event timestamp", boundary_bad == 0,
          {"probes": boundary_checked, "mismatches": boundary_bad})

    baseline = HERE / "v0_1_sha256_before.txt"
    changed = []
    hashed = 0
    if baseline.exists():
        for line in baseline.read_text().splitlines():
            digest, name = line.split(maxsplit=1)
            p = ROOT / name
            h = hashlib.sha256()
            if p.exists():
                with p.open("rb") as f:
                    for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
                        h.update(chunk)
            if not p.exists() or h.hexdigest() != digest:
                changed.append(name)
            hashed += 1
        check("v0.1 source and staging files unchanged since baseline", not changed,
              {"files_checked": hashed, "changed": changed})

    public_files = sorted(p.name for p in (V2 / "public").iterdir())
    allowed = {"match_stats.parquet","lineups.parquet","joined_timeline_public.parquet"}
    check("public directory contains only expected public tables", set(public_files) == allowed,
          {"files": public_files})

    card_diff = records(con, """
      WITH last_state AS (
        SELECT * FROM states QUALIFY row_number() OVER(PARTITION BY match_id ORDER BY ts DESC)=1
      ), z AS (
        SELECT s.*, 
          CASE WHEN side='home' THEN x.yellow_cards_home ELSE x.yellow_cards_away END AS event_yellow,
          CASE WHEN side='home' THEN x.red_cards_home ELSE x.red_cards_away END AS event_red
        FROM s JOIN last_state x USING(match_id)
      )
      SELECT count(*) FILTER(WHERE yellow_cards<>event_yellow) AS yellow_differences,
             count(*) FILTER(WHERE red_cards<>event_red) AS red_differences
      FROM z
    """)[0]
    undated = records(con, """
      SELECT match_id,event_type,period FROM e WHERE timestamp_utc IS NULL
      ORDER BY match_id,event_seq
    """)
    files = []
    for p in sorted(V2.rglob("*.parquet")):
        files.append({"path": str(p), "rows": pq.ParquetFile(p).metadata.num_rows,
                      "bytes": p.stat().st_size})
    report = {
        "status": "passed" if all(c["passed"] for c in checks) else "failed",
        "published": False,
        "coverage": coverage,
        "lineup_counts": records(con, """
          SELECT count(*) FILTER(WHERE starter) AS starters,
                 count(*) FILTER(WHERE NOT starter) AS substitutes,
                 count(*) FILTER(WHERE NOT starter AND final_subbed_in) AS substitutes_used
          FROM l""")[0],
        "missing_fields": missing,
        "undated_events_ignored": undated,
        "red_cards_to_already_departed_players": incidents,
        "card_comparison_to_final_box_scores": card_diff,
        "timelines": timeline_reports,
        "files": files,
        "checks": checks,
        "failed_checks": [c["name"] for c in checks if not c["passed"]],
        "duration_seconds": round(time.time() - started, 2),
    }
    REPORT.write_text(json.dumps(report, indent=2, ensure_ascii=False, default=str) + "\n")
    print(f"Validation {report['status']}; report: {REPORT}")
    if report["failed_checks"]:
        raise SystemExit(1)

if __name__ == "__main__":
    main()

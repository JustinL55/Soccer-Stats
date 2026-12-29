#!/usr/bin/env python3
from pathlib import Path
"""Append causal running match state to both v0.1 timelines."""
import argparse, re, shutil, sys, time
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
from paths import DEFAULT_V1, DEFAULT_V2, ROOT

SRC = DEFAULT_V1
OUT = DEFAULT_V2
FILES = [
    ("public/joined_timeline_public.parquet", "public/joined_timeline_public.parquet"),
    ("local_kalshi/joined_timeline_with_kalshi.parquet", "local_kalshi/joined_timeline_with_kalshi.parquet"),
]
PERIODS = np.array(["pre_match", "first_half", "halftime", "second_half", "full_time"], dtype=object)
COUNTS = ["score_home", "score_away", "score_diff", "red_cards_home", "red_cards_away",
          "man_advantage", "yellow_cards_home", "yellow_cards_away", "subs_home", "subs_away"]
NEW_FIELDS = (
    [pa.field(c, pa.int16(), nullable=False) for c in COUNTS]
    + [
        pa.field("elapsed_seconds_since_kickoff", pa.int32()),
        pa.field("current_period", pa.string(), nullable=False),
        pa.field("in_stoppage_time", pa.bool_()),
        pa.field("state_last_event_timestamp_utc", pa.timestamp("us", tz="UTC")),
        pa.field("state_event_count", pa.int16(), nullable=False),
    ]
)
NONE = np.iinfo(np.int64).min

def micros(s):
    return pd.DatetimeIndex(s).as_unit("us").asi8

def player_names(typ, text):
    text = text if isinstance(text, str) else ""
    if typ == "substitution":
        m = re.match(r"^Substitution, .*?\. (.+?) replaces (.+?)\.?$", text)
        return (m.group(1), m.group(2)) if m else (None, None)
    if typ == "red-card":
        m = re.match(r"^(?:Second yellow card to )?(.+?) \(", text)
        return (None, m.group(1)) if m else (None, None)
    return (None, None)

def prepare(match, events):
    all_events = events.sort_values("event_seq", kind="stable")
    typed = all_events[all_events.timestamp_utc.notna()].sort_values(
        ["timestamp_utc", "event_seq"], kind="stable")
    kickoff_missing = bool(((all_events.event_type == "kickoff") & all_events.timestamp_utc.isna()).any())
    second_missing = bool(((all_events.event_type == "start-2nd-half") & all_events.timestamp_utc.isna()).any())
    times = micros(typed.timestamp_utc)
    c = dict.fromkeys(COUNTS, 0)
    phase = 0
    kickoff = period_start = None
    on_pitch_reds = {"home": 0, "away": 0}
    off_players = {"home": set(), "away": set()}
    observed_stoppage = False
    rows, extras = [], []
    teams = {match.home_team: "home", match.away_team: "away"}

    for i, x in enumerate(typed.itertuples(index=False)):
        t = int(times[i])
        typ = x.event_type
        side = teams.get(x.team)
        relevant = bool(x.scoring_play) or typ in ("red-card", "yellow-card", "substitution")
        if relevant and side is None:
            raise ValueError(f"Unmapped event team: {match.match_id} {x.event_id} {x.team}")

        if typ == "kickoff":
            phase = 1
            kickoff = period_start = t
            observed_stoppage = False
        elif typ == "halftime":
            phase = 2
            period_start = None
        elif typ == "start-2nd-half":
            phase = 3
            period_start = t
            observed_stoppage = False
        elif typ == "end-regular-time":
            phase = 4
            period_start = None
        elif kickoff_missing and phase == 0 and x.period == 1:
            # The first timestamped event proves play has begun; exact kickoff remains unknown.
            phase = 1
            period_start = None
        elif (second_missing and phase == 2 and x.period == 2
              and not (typ == "substitution" and x.clock_seconds == 2700)):
            # Halftime substitutions are tagged period 2 before the second half starts.
            phase = 3
            period_start = None

        if phase in (1, 3) and x.period == (1 if phase == 1 else 2):
            if isinstance(x.clock_display, str) and "+" in x.clock_display:
                observed_stoppage = True

        if bool(x.scoring_play):
            c[f"score_{side}"] += 1
        if typ == "yellow-card":
            c[f"yellow_cards_{side}"] += 1
        elif typ == "red-card":
            c[f"red_cards_{side}"] += 1
            _, name = player_names(typ, x.text)
            if name is None or name not in off_players[side]:
                on_pitch_reds[side] += 1
            if name is not None:
                off_players[side].add(name)
        elif typ == "substitution":
            c[f"subs_{side}"] += 1
            incoming, outgoing = player_names(typ, x.text)
            if outgoing is not None:
                off_players[side].add(outgoing)

        c["score_diff"] = c["score_home"] - c["score_away"]
        c["man_advantage"] = on_pitch_reds["away"] - on_pitch_reds["home"]
        rows.append([c[k] for k in COUNTS])
        extras.append((phase, NONE if kickoff is None else kickoff,
                       NONE if period_start is None else period_start, observed_stoppage))

    # Prepend an initial state for observations before the first timestamped event.
    counts = np.zeros((len(rows) + 1, len(COUNTS)), dtype=np.int16)
    if rows:
        counts[1:] = np.asarray(rows, dtype=np.int16)
    extras = [(0, NONE, NONE, False)] + extras
    ex = np.asarray(extras, dtype=np.int64)
    return {"times": times, "counts": counts, "ex": ex}

def enrich(table, states):
    n = len(table)
    ts = table["timestamp_utc"].cast(pa.int64()).to_numpy(zero_copy_only=False)
    if table["timestamp_utc"].null_count or table["match_id"].null_count:
        raise ValueError("Timeline contains null match or timestamp")
    encoded = table["match_id"].combine_chunks().dictionary_encode() if isinstance(table["match_id"], pa.ChunkedArray) else table["match_id"].dictionary_encode()
    codes = encoded.indices.to_numpy(zero_copy_only=False)
    ids = encoded.dictionary.to_pylist()

    counts = np.zeros((n, len(COUNTS)), dtype=np.int16)
    elapsed = np.zeros(n, dtype=np.int32)
    elapsed_valid = np.zeros(n, dtype=bool)
    phase = np.zeros(n, dtype=np.int8)
    stop = np.zeros(n, dtype=bool)
    stop_valid = np.ones(n, dtype=bool)
    last = np.zeros(n, dtype=np.int64)
    last_valid = np.zeros(n, dtype=bool)
    event_count = np.zeros(n, dtype=np.int16)

    order = np.argsort(codes, kind="stable")
    boundaries = np.searchsorted(codes[order], np.arange(len(ids) + 1))
    for k, mid in enumerate(ids):
        ix = order[boundaries[k]:boundaries[k + 1]]
        st = states[mid]
        t = ts[ix]
        # searchsorted(..., right) includes every event at exactly the observation time.
        idx = np.searchsorted(st["times"], t, side="right")
        ex = st["ex"][idx]
        counts[ix] = st["counts"][idx]
        ph = ex[:, 0]
        ko, ps, obs_stop = ex[:, 1], ex[:, 2], ex[:, 3].astype(bool)
        phase[ix] = ph
        has = idx > 0
        last_valid[ix] = has
        if len(st["times"]):
            last[ix] = np.where(has, st["times"][np.maximum(idx - 1, 0)], 0)
        event_count[ix] = idx
        known = ko != NONE
        elapsed_valid[ix] = known
        elapsed[ix] = np.where(known, (t - np.where(known, ko, t)) // 1_000_000, 0).astype(np.int32)
        active = (ph == 1) | (ph == 3)
        known_ps = ps != NONE
        exact_stop = active & known_ps & ((t - np.where(known_ps, ps, t)) >= 2700 * 1_000_000)
        stop[ix] = exact_stop | (active & ~known_ps & obs_stop)
        stop_valid[ix] = ~(active & ~known_ps & ~obs_stop)

    out = table
    for j, name in enumerate(COUNTS):
        out = out.append_column(NEW_FIELDS[j], pa.array(counts[:, j], type=pa.int16()))
    lookup = {f.name: f for f in NEW_FIELDS}
    values = {
        "elapsed_seconds_since_kickoff": pa.array(elapsed, mask=~elapsed_valid, type=pa.int32()),
        "current_period": pa.DictionaryArray.from_arrays(pa.array(phase), pa.array(PERIODS.tolist())).cast(pa.string()),
        "in_stoppage_time": pa.array(stop, mask=~stop_valid, type=pa.bool_()),
        "state_last_event_timestamp_utc": pa.array(last, mask=~last_valid, type=pa.timestamp("us", tz="UTC")),
        "state_event_count": pa.array(event_count, type=pa.int16()),
    }
    for name, arr in values.items():
        out = out.append_column(lookup[name], arr)
    return out

def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--root", default=str(ROOT), help="repository root (default: parent of v0_2/)")
    ap.add_argument("--src", default=None, help="v0.1 dataset directory (default: <root>/dataset_v0_1)")
    ap.add_argument("--out", default=None, help="v0.2 output directory (default: <root>/dataset_v0_2)")
    return ap.parse_args(argv)

def main(argv=None):
    global ROOT, SRC, OUT
    args = parse_args(argv)
    ROOT = Path(args.root).resolve()
    SRC = Path(args.src).resolve() if args.src else ROOT / "dataset_v0_1"
    OUT = Path(args.out).resolve() if args.out else ROOT / "dataset_v0_2"
    matches = pd.read_parquet(SRC / "public/matches.parquet")
    events = pd.read_parquet(SRC / "public/match_events.parquet")
    groups = {mid: g for mid, g in events.groupby("match_id", sort=False)}
    states = {m.match_id: prepare(m, groups.get(m.match_id, events.iloc[:0])) for m in matches.itertuples(index=False)}
    local = OUT / "local_kalshi"
    local.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(SRC / "local_kalshi/README.md", local / "README.md")
    for src_rel, dst_rel in FILES:
        start = time.time()
        src, dst = SRC / src_rel, OUT / dst_rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_suffix(".parquet.tmp")
        f = pq.ParquetFile(src)
        collisions = set(f.schema_arrow.names) & {x.name for x in NEW_FIELDS}
        if collisions:
            raise ValueError(f"Column collisions: {collisions}")
        schema = pa.schema(list(f.schema_arrow) + NEW_FIELDS, metadata=f.schema_arrow.metadata)
        written = 0
        with pq.ParquetWriter(tmp, schema, compression="zstd") as w:
            for batch in f.iter_batches(batch_size=250_000):
                table = pa.Table.from_batches([batch])
                w.write_table(enrich(table, states).replace_schema_metadata(schema.metadata).cast(schema))
                written += batch.num_rows
        tmp.replace(dst)
        print(f"{dst}: {written:,} rows in {time.time()-start:.1f}s", flush=True)

if __name__ == "__main__":
    main()

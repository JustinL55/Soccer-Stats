"""Crash-safe per-match writers.

Layout (one directory per match):
  <out>/<league>/<YYYYMMDD>_<espn_event_id>_<home>_vs_<away>/
      manifest.json                         public: fixture + venue ids
      public/polymarket_orderbook/part-*.parquet
      public/espn_live_stats/part-*.parquet
      local_kalshi/kalshi_orderbook/part-*.parquet   (never publish: Kalshi terms)

Rows are appended to JSONL immediately (durable) and compacted into Parquet part
files every flush interval and at shutdown.
"""
from __future__ import annotations

import json
import re
import threading
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

F = pa.float64()
S = pa.string()
I = pa.int64()
B = pa.bool_()

POLY_SCHEMA = pa.schema([
    ("feed_seen_utc", S), ("venue_ts_utc", S), ("feed_latency_ms", F),
    ("match_id", S), ("league", S), ("espn_event_id", S), ("polymarket_event_slug", S),
    ("outcome", S), ("asset_id", S), ("event_type", S), ("seq", I),
    ("yes_bid", F), ("yes_bid_size", F), ("yes_ask", F), ("yes_ask_size", F),
    ("mid", F), ("spread", F), ("last_price", F),
    ("trade_price", F), ("trade_size", F), ("trade_side", S),
    ("bid_levels", I), ("ask_levels", I), ("bid_depth_total", F), ("ask_depth_total", F),
    ("depth_top5_json", S), ("source", S),
])

KALSHI_SCHEMA = pa.schema([
    ("feed_seen_utc", S), ("request_started_utc", S), ("request_latency_ms", F), ("http_status", I),
    ("match_id", S), ("league", S), ("espn_event_id", S), ("kalshi_event_ticker", S),
    ("outcome", S), ("market_ticker", S),
    ("yes_bid", F), ("yes_bid_size", F), ("yes_ask", F), ("yes_ask_size", F),
    ("mid", F), ("spread", F), ("last_price", F),
    ("yes_bid_levels", I), ("no_bid_levels", I), ("yes_bid_depth_total", F), ("no_bid_depth_total", F),
    ("depth_top5_json", S), ("depth_full_json", S), ("source", S),
])

_ESPN_STATS = ["shots", "shots_on_target", "possession_pct", "corners", "fouls", "yellow_cards",
               "red_cards", "saves", "offsides", "blocked_shots", "passes", "accurate_passes", "penalty_kicks"]
ESPN_SCHEMA = pa.schema(
    [("feed_seen_utc", S), ("request_started_utc", S), ("request_latency_ms", F), ("http_status", I),
     ("match_id", S), ("league", S), ("espn_event_id", S), ("home_team", S), ("away_team", S),
     ("status_name", S), ("status_state", S), ("status_detail", S), ("completed", B),
     ("period", I), ("display_clock", S), ("clock_seconds", F), ("home_score", I), ("away_score", I),
     ("match_stats_available", B), ("key_events_count", I)]
    + [(f"{side}_{k}", F) for k in _ESPN_STATS for side in ("home", "away")]
    + [("last_key_event_type", S), ("last_key_event_clock", S), ("last_key_event_wallclock_utc", S),
       ("source", S), ("error", S)]
)


def slugify(s: str) -> str:
    s = re.sub(r"[^A-Za-z0-9]+", "_", s or "").strip("_")
    return s or "unknown"


class TableWriter:
    def __init__(self, directory: Path, name: str, schema: pa.Schema):
        self.dir = directory
        self.name = name
        self.schema = schema
        self.dir.mkdir(parents=True, exist_ok=True)
        self.jsonl = self.dir / f"{name}.jsonl"
        self.parts = self.dir / name
        self.parts.mkdir(exist_ok=True)
        self.buf: list[dict] = []
        self.lock = threading.Lock()
        self.rows_written = 0
        self.part_no = len(list(self.parts.glob("part-*.parquet")))

    def append(self, row: dict) -> None:
        line = json.dumps(row, default=str)
        with self.lock:
            with open(self.jsonl, "a") as f:
                f.write(line + "\n")
            self.buf.append(row)

    def flush(self) -> int:
        with self.lock:
            rows, self.buf = self.buf, []
        if not rows:
            return 0
        cols = {f.name: [] for f in self.schema}
        for r in rows:
            for f in self.schema:
                v = r.get(f.name)
                if v is not None and pa.types.is_floating(f.type):
                    v = float(v)
                elif v is not None and pa.types.is_integer(f.type):
                    v = int(v)
                elif v is not None and pa.types.is_string(f.type) and not isinstance(v, str):
                    v = str(v)
                cols[f.name].append(v)
        table = pa.Table.from_pydict(cols, schema=self.schema)
        self.part_no += 1
        path = self.parts / f"part-{self.part_no:05d}.parquet"
        tmp = path.with_suffix(".parquet.tmp")
        pq.write_table(table, tmp, compression="zstd")
        tmp.replace(path)
        self.rows_written += len(rows)
        return len(rows)

    def compact(self) -> Path | None:
        """Merge part files into <name>.parquet (single-file convenience copy)."""
        self.flush()
        files = sorted(self.parts.glob("part-*.parquet"))
        if not files:
            return None
        table = pa.concat_tables([pq.read_table(p) for p in files])
        out = self.dir / f"{self.name}.parquet"
        tmp = out.with_suffix(".parquet.tmp")
        pq.write_table(table, tmp, compression="zstd")
        tmp.replace(out)
        return out


class MatchStore:
    def __init__(self, out_root: Path, match: dict):
        day = match["kickoff_utc"][:10].replace("-", "")
        name = f"{day}_{match['espn_event_id']}_{slugify(match.get('home_team'))}_vs_{slugify(match.get('away_team'))}"
        self.dir = Path(out_root) / match["league"] / name
        self.poly = TableWriter(self.dir / "public", "polymarket_orderbook", POLY_SCHEMA)
        self.espn = TableWriter(self.dir / "public", "espn_live_stats", ESPN_SCHEMA)
        self.kalshi = TableWriter(self.dir / "local_kalshi", "kalshi_orderbook", KALSHI_SCHEMA)
        (self.dir / "local_kalshi" / "README.txt").write_text(
            "Kalshi order-book snapshots captured locally from Kalshi's public API.\n"
            "Kalshi's terms restrict redistribution of its market data: keep this folder local and do not upload it to Hugging Face.\n")

    def flush_all(self):
        for w in (self.poly, self.espn, self.kalshi):
            w.flush()

    def compact_all(self):
        return {w.name: str(p) for w in (self.poly, self.espn, self.kalshi) if (p := w.compact())}

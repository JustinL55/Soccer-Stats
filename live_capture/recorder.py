#!/usr/bin/env python3
"""Track B live soccer capture recorder.

Captures, per match, with our own UTC receive timestamp (feed_seen_utc):
  * Polymarket CLOB WebSocket order-book snapshots/updates + trades (YES tokens of home/draw/away)
  * Kalshi order-book snapshots via public REST polling (Kalshi WebSocket requires API keys)
  * ESPN live summary: score, clock, period, status and box-score stats every 15 s

Outputs (per match) under live_capture/data/<league>/<date>_<espn_id>_<home>_vs_<away>/:
  public/polymarket_orderbook.parquet, public/espn_live_stats.parquet, manifest.json
  local_kalshi/kalshi_orderbook.parquet   (local only; Kalshi terms restrict redistribution)

Commands:
  list    show upcoming fixtures in the configured leagues with resolved venue ids
  record  record specific match(es) (by ESPN id) or every fixture in a window, for a fixed duration
  daemon  matchday daemon: keeps discovering fixtures and records each from T-pre to full time
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import websockets  # noqa: E402

from lc_common import CLOB, ESPN, KALSHI, POLY_WS, DEFAULT_OUT, get_json, iso_utc, parse_utc, utcnow, write_json_atomic  # noqa: E402
from discovery import discover, load_registry, select_leagues  # noqa: E402
from books import PolymarketState, kalshi_book_row  # noqa: E402
from espn_live import parse_summary, error_row  # noqa: E402
from writer import MatchStore  # noqa: E402

log = logging.getLogger("live_capture")


class MatchRecorder:
    def __init__(self, match: dict, out_root: Path, *, kalshi_interval=1.5, espn_interval=15.0,
                 snapshot_interval=30.0, stop_at: datetime | None = None, max_after_end_s=180.0):
        self.match = match
        self.store = MatchStore(out_root, match)
        self.kalshi_interval = kalshi_interval
        self.espn_interval = espn_interval
        self.snapshot_interval = snapshot_interval
        self.stop_at = stop_at
        self.max_after_end_s = max_after_end_s
        self.stop = asyncio.Event()
        self.poly_state = PolymarketState(match)
        self.stats = {"poly_ws_connects": 0, "poly_ws_messages": 0, "poly_rows": 0, "kalshi_requests": 0,
                      "kalshi_errors": 0, "kalshi_rows": 0, "espn_requests": 0, "espn_errors": 0, "espn_rows": 0,
                      "poly_rest_checks": 0, "poly_rest_top_mismatch": 0}
        self.espn_finished_at: float | None = None
        self.last_espn_state = None
        self.started_utc = None
        self.errors: list[str] = []

    # ------------------------------------------------------------ Polymarket
    async def polymarket_ws(self):
        tokens = list(self.poly_state.token_outcome)
        if not tokens:
            log.warning("%s: no Polymarket tokens resolved; skipping Polymarket", self.match["match_id"])
            return
        backoff = 1.0
        while not self.stop.is_set():
            try:
                async with websockets.connect(POLY_WS, open_timeout=15, ping_interval=None, max_size=2**24) as ws:
                    self.stats["poly_ws_connects"] += 1
                    await ws.send(json.dumps({"assets_ids": tokens, "type": "market", "custom_feature_enabled": True}))
                    backoff = 1.0
                    last_ping = time.monotonic()
                    while not self.stop.is_set():
                        if time.monotonic() - last_ping > 10:
                            await ws.send("PING")
                            last_ping = time.monotonic()
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                        except asyncio.TimeoutError:
                            continue
                        seen = iso_utc()
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", "replace")
                        if raw.strip() in ("PONG", "PING", ""):
                            continue
                        try:
                            data = json.loads(raw)
                        except ValueError:
                            continue
                        for msg in (data if isinstance(data, list) else [data]):
                            self.stats["poly_ws_messages"] += 1
                            for row in self.poly_state.handle(msg, seen):
                                self.store.poly.append(row)
                                self.stats["poly_rows"] += 1
            except asyncio.CancelledError:
                raise
            except Exception as ex:  # reconnect
                self.errors.append(f"poly_ws:{ex!r}"[:300])
                log.warning("%s: Polymarket WS error %r; reconnecting in %.0fs", self.match["match_id"], ex, backoff)
                try:
                    await asyncio.wait_for(self.stop.wait(), timeout=backoff)
                except asyncio.TimeoutError:
                    pass
                backoff = min(backoff * 2, 30.0)

    async def polymarket_snapshots(self):
        """Periodic REST /book snapshot: heartbeat rows + cross-check of WS-maintained top of book."""
        tokens = list(self.poly_state.token_outcome)
        if not tokens or self.snapshot_interval <= 0:
            return
        while not self.stop.is_set():
            for tok in tokens:
                st, data, lat, seen = await asyncio.to_thread(get_json, f"{CLOB}/book", {"token_id": tok}, 2)
                if st == 200 and isinstance(data, dict):
                    book = self.poly_state.books[tok]
                    ws_top = book.top() if book.initialized else None
                    snap = PolymarketState(self.match)
                    snap.books[tok].load_snapshot(data.get("bids"), data.get("asks"))
                    snap.books[tok].last_price = book.last_price
                    lp = data.get("last_trade_price")
                    row = snap._row(tok, "rest_snapshot", seen, None)
                    if lp not in (None, ""):
                        try:
                            row["last_price"] = float(lp)
                        except ValueError:
                            pass
                    row["source"] = "polymarket_clob_rest_book"
                    row["request_latency_ms"] = round(lat, 1) if lat is not None else None
                    self.store.poly.append(row)
                    self.stats["poly_rows"] += 1
                    if ws_top is not None:
                        self.stats["poly_rest_checks"] += 1
                        if (ws_top[0], ws_top[2]) != (row["yes_bid"], row["yes_ask"]):
                            self.stats["poly_rest_top_mismatch"] += 1
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=self.snapshot_interval)
            except asyncio.TimeoutError:
                pass

    # ------------------------------------------------------------ Kalshi
    async def kalshi_poll(self):
        tick = {o: t["ticker"] for o, t in (self.match.get("kalshi") or {}).items() if t.get("ticker")}
        if not tick:
            log.warning("%s: no Kalshi tickers resolved; skipping Kalshi", self.match["match_id"])
            return

        async def one(outcome, ticker):
            started = iso_utc()
            st, data, lat, seen = await asyncio.to_thread(
                get_json, f"{KALSHI}/markets/{ticker}/orderbook", None, 2)
            self.stats["kalshi_requests"] += 1
            if st == 200 and isinstance(data, dict):
                row = kalshi_book_row(self.match, outcome, ticker, data, seen, started, lat, st)
                self.store.kalshi.append(row)
                self.stats["kalshi_rows"] += 1
            else:
                self.stats["kalshi_errors"] += 1

        while not self.stop.is_set():
            t0 = time.monotonic()
            await asyncio.gather(*(one(o, t) for o, t in tick.items()))
            wait = max(0.05, self.kalshi_interval - (time.monotonic() - t0))
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=wait)
            except asyncio.TimeoutError:
                pass

    # ------------------------------------------------------------ ESPN
    async def espn_poll(self, stop_on_final: bool):
        league_slug = self.match["espn_league"]
        while not self.stop.is_set():
            t0 = time.monotonic()
            started = iso_utc()
            st, data, lat, seen = await asyncio.to_thread(
                get_json, f"{ESPN}/{league_slug}/summary", {"event": self.match["espn_event_id"]}, 2)
            self.stats["espn_requests"] += 1
            if st == 200 and isinstance(data, dict):
                row = parse_summary(self.match, data, seen, started, lat, st)
                self.last_espn_state = row.get("status_state")
                if row.get("status_state") == "post" or row.get("completed"):
                    if self.espn_finished_at is None:
                        self.espn_finished_at = time.monotonic()
            else:
                self.stats["espn_errors"] += 1
                row = error_row(self.match, seen, started, st, data)
            self.store.espn.append(row)
            self.stats["espn_rows"] += 1
            if stop_on_final and self.espn_finished_at and time.monotonic() - self.espn_finished_at > self.max_after_end_s:
                log.info("%s: ESPN reports finished; stopping capture", self.match["match_id"])
                self.stop.set()
                break
            wait = max(0.5, self.espn_interval - (time.monotonic() - t0))
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=wait)
            except asyncio.TimeoutError:
                pass

    async def flusher(self, every=10.0):
        while not self.stop.is_set():
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=every)
            except asyncio.TimeoutError:
                pass
            await asyncio.to_thread(self.store.flush_all)

    async def deadline(self):
        while not self.stop.is_set():
            if self.stop_at and utcnow() >= self.stop_at:
                self.stop.set()
                break
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=0.5)
            except asyncio.TimeoutError:
                pass

    def write_manifest(self, extra=None):
        m = {k: v for k, v in self.match.items() if k not in ("home_names", "away_names")}
        m["capture_started_utc"] = self.started_utc
        m["capture_ended_utc"] = iso_utc()
        m["stats"] = self.stats
        m["polymarket_ws_event_counts"] = self.poly_state.counts
        m["errors"] = self.errors[-20:]
        m["compliance"] = "local_kalshi/ holds Kalshi data captured locally; do not redistribute."
        if extra:
            m.update(extra)
        write_json_atomic(self.store.dir / "manifest.json", m)

    async def run(self, duration: float | None = None, stop_on_final=False, external_stop: asyncio.Event | None = None):
        self.started_utc = iso_utc()
        if duration is not None:
            end = utcnow() + timedelta(seconds=duration)
            self.stop_at = min(self.stop_at, end) if self.stop_at else end
        log.info("recording %s %s vs %s (kickoff %s) -> %s", self.match["match_id"], self.match.get("home_team"),
                 self.match.get("away_team"), self.match["kickoff_utc"], self.store.dir)
        tasks = [
            asyncio.create_task(self.polymarket_ws()),
            asyncio.create_task(self.polymarket_snapshots()),
            asyncio.create_task(self.kalshi_poll()),
            asyncio.create_task(self.espn_poll(stop_on_final)),
            asyncio.create_task(self.flusher()),
            asyncio.create_task(self.deadline()),
        ]
        if external_stop is not None:
            async def watch():
                while not self.stop.is_set():
                    if external_stop.is_set():
                        self.stop.set()
                        break
                    await asyncio.sleep(0.5)
            tasks.append(asyncio.create_task(watch()))
        await self.stop.wait()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        paths = await asyncio.to_thread(self.store.compact_all)
        self.write_manifest({"outputs": paths})
        log.info("finished %s: %s", self.match["match_id"], json.dumps(self.stats))
        return {"match_id": self.match["match_id"], "dir": str(self.store.dir), "stats": self.stats, "outputs": paths}


# ------------------------------------------------------------------ CLI helpers
def _window(args):
    now = utcnow()
    start = parse_utc(args.start) if getattr(args, "start", None) else now - timedelta(hours=getattr(args, "lookback_hours", 3.0))
    end = parse_utc(args.end) if getattr(args, "end", None) else now + timedelta(days=getattr(args, "days", 7.0))
    return start, end


def cmd_list(args):
    reg = select_leagues(load_registry(args.registry), args.leagues)
    start, end = _window(args)
    fx = discover(reg, start, end)
    from zoneinfo import ZoneInfo
    pt = ZoneInfo("America/Los_Angeles")
    for f in fx:
        ko = parse_utc(f["kickoff_utc"])
        pm = ",".join(sorted((f.get("polymarket") or {}).keys())) or "-"
        ka = ",".join(sorted((f.get("kalshi") or {}).keys())) or "-"
        print(f"{f['league']:6} {f['espn_event_id']}  {f['kickoff_utc']}  {ko.astimezone(pt).strftime('%a %b %d %H:%M %Z')}  "
              f"{f['home_team']} vs {f['away_team']}  [{f['status_name']}]  poly={f.get('polymarket_event_slug') or '-'} ({pm})  "
              f"kalshi={f.get('kalshi_event_ticker') or '-'} ({ka}){'  notes=' + f['resolve_notes'] if f.get('resolve_notes') else ''}")
    if args.json:
        write_json_atomic(Path(args.json), [{k: v for k, v in f.items() if k not in ("home_names", "away_names")} for f in fx])
        print(f"wrote {args.json}")
    print(f"{len(fx)} fixtures between {iso_utc(start)} and {iso_utc(end)} in {', '.join(reg)}")
    return fx


async def _run_many(recs, duration, stop_on_final, external_stop):
    return await asyncio.gather(*(r.run(duration, stop_on_final, external_stop) for r in recs))


def _install_signals(stop_event):
    loop = asyncio.get_running_loop()
    for s in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(s, stop_event.set)
        except (NotImplementedError, RuntimeError):
            pass


def cmd_record(args):
    reg_all = load_registry(args.registry)
    reg = select_leagues(reg_all, args.leagues)
    now = utcnow()
    if args.espn_id:
        start, end = now - timedelta(days=args.search_days), now + timedelta(days=args.search_days)
    else:
        start, end = _window(args)
    fx = discover(reg, start, end)
    if args.espn_id:
        ids = {x.strip() for x in args.espn_id.split(",")}
        fx = [f for f in fx if f["espn_event_id"] in ids]
        missing = ids - {f["espn_event_id"] for f in fx}
        if missing:
            raise SystemExit(f"ESPN ids not found in +/-{args.search_days} days for leagues {', '.join(reg)}: {sorted(missing)}")
    elif not args.all_in_window:
        # default: fixtures that are live or kick off within the next --within-hours
        fx = [f for f in fx if f["status_state"] == "in" or
              (f["status_state"] == "pre" and parse_utc(f["kickoff_utc"]) <= now + timedelta(hours=args.within_hours))]
    if not fx:
        raise SystemExit("no fixtures selected")
    out = Path(args.out)
    recs = [MatchRecorder(f, out, kalshi_interval=args.kalshi_interval, espn_interval=args.espn_interval,
                          snapshot_interval=args.snapshot_interval) for f in fx]

    async def main():
        stop_event = asyncio.Event()
        _install_signals(stop_event)
        return await _run_many(recs, args.duration, args.stop_on_final, stop_event)

    results = asyncio.run(main())
    print(json.dumps(results, indent=2, default=str))


def drain_buffer_seconds(run_for, drain_hours, max_match_hours) -> float | None:
    """Seconds of remaining runtime required before the daemon may start a new match."""
    if not run_for:
        return None
    hours = max_match_hours if drain_hours is None else drain_hours
    return float(hours) * 3600.0


def remaining_runtime_seconds(started_mono: float, run_for, now_mono: float) -> float | None:
    if run_for is None:
        return None
    return float(run_for) - (now_mono - started_mono)


def accepting_new_matches(remaining, drain_seconds) -> bool:
    """False once --run-for is set and remaining runtime is below the drain buffer."""
    if remaining is None:
        return True
    if drain_seconds is None:
        return remaining > 0
    return remaining >= drain_seconds


def should_exit_after_drain(allow_new: bool, active_count: int) -> bool:
    """Exit once new matches are refused and every already-active match has finished."""
    return (not allow_new) and active_count == 0


def cmd_daemon(args):
    reg = select_leagues(load_registry(args.registry), args.leagues)
    out = Path(args.out)
    pre = timedelta(minutes=args.pre_minutes)
    max_len = timedelta(hours=args.max_match_hours)
    drain_s = drain_buffer_seconds(args.run_for, getattr(args, "drain_hours", None), args.max_match_hours)

    async def main():
        stop_event = asyncio.Event()
        _install_signals(stop_event)
        active: dict[str, asyncio.Task] = {}
        done: set[str] = set()
        started = time.monotonic()
        drain_logged = False
        log.info("daemon: leagues=%s out=%s pre=%s min lookahead=%sh", ",".join(reg), out, args.pre_minutes, args.lookahead_hours)
        if args.run_for:
            log.info("daemon: run-for=%.0fs drain-buffer=%.0fs", args.run_for, drain_s or 0.0)
        while not stop_event.is_set():
            now = utcnow()
            remaining = remaining_runtime_seconds(started, args.run_for, time.monotonic())
            allow_new = accepting_new_matches(remaining, drain_s)
            try:
                fx = await asyncio.to_thread(discover, reg, now - max_len, now + timedelta(hours=args.lookahead_hours))
            except Exception as ex:
                log.warning("discovery failed: %r", ex)
                fx = []
            if allow_new:
                for f in fx:
                    mid = f["match_id"]
                    if mid in active or mid in done:
                        continue
                    ko = parse_utc(f["kickoff_utc"])
                    if f.get("completed") or f.get("status_state") == "post":
                        continue
                    if ko - pre <= now <= ko + max_len and (f.get("polymarket") or f.get("kalshi")):
                        rec = MatchRecorder(f, out, kalshi_interval=args.kalshi_interval, espn_interval=args.espn_interval,
                                            snapshot_interval=args.snapshot_interval, stop_at=ko + max_len)
                        active[mid] = asyncio.create_task(rec.run(None, True, stop_event))
                        log.info("daemon: started %s (%s vs %s)", mid, f["home_team"], f["away_team"])
            elif not drain_logged:
                log.info("daemon: drain mode, remaining %.0fs < buffer %.0fs; not starting new matches",
                         remaining or 0.0, drain_s or 0.0)
                drain_logged = True
            log.info("daemon: %d fixtures in window, %d recording, %d finished", len(fx), len(active), len(done))
            for mid, t in list(active.items()):
                if t.done():
                    done.add(mid)
                    active.pop(mid)
                    if t.exception():
                        log.error("recorder %s failed: %r", mid, t.exception())
            if should_exit_after_drain(allow_new, len(active)):
                log.info("daemon: drain complete, exiting")
                break
            if args.exit_when_idle and not active and time.monotonic() - started > 60:
                # nothing live and nothing starting within the lookahead window
                upcoming = [f for f in fx if not f.get("completed") and parse_utc(f["kickoff_utc"]) - pre > utcnow()]
                if not upcoming:
                    log.info("daemon: idle, exiting")
                    break
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=args.discovery_interval)
            except asyncio.TimeoutError:
                pass
        if active:
            # SIGINT/SIGTERM still stops recorders via stop_event; drain lets them finish first.
            await asyncio.gather(*active.values(), return_exceptions=True)

    asyncio.run(main())


def build_parser():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--registry", default=None, help="league registry JSON (default live_capture/leagues.json)")
    p.add_argument("--leagues", default="enabled", help="enabled | all | comma list, e.g. epl,ucl,laliga")
    p.add_argument("--out", default=str(DEFAULT_OUT), help="output root (default live_capture/data)")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)

    pl = sub.add_parser("list", help="list fixtures and resolved venue ids")
    pl.add_argument("--days", type=float, default=7.0)
    pl.add_argument("--lookback-hours", type=float, default=3.0)
    pl.add_argument("--start")
    pl.add_argument("--end")
    pl.add_argument("--json", help="also write fixtures to this JSON file")
    pl.set_defaults(func=cmd_list)

    pr = sub.add_parser("record", help="record selected matches for a fixed duration")
    pr.add_argument("--espn-id", help="comma-separated ESPN event ids")
    pr.add_argument("--search-days", type=float, default=10.0, help="search window around now when using --espn-id")
    pr.add_argument("--all-in-window", action="store_true")
    pr.add_argument("--within-hours", type=float, default=24.0)
    pr.add_argument("--days", type=float, default=7.0)
    pr.add_argument("--lookback-hours", type=float, default=3.0)
    pr.add_argument("--start")
    pr.add_argument("--end")
    pr.add_argument("--duration", type=float, default=None, help="seconds to record (default: until Ctrl-C)")
    pr.add_argument("--stop-on-final", action="store_true", help="stop a match ~3 min after ESPN reports full time")
    pr.add_argument("--kalshi-interval", type=float, default=1.5)
    pr.add_argument("--espn-interval", type=float, default=15.0)
    pr.add_argument("--snapshot-interval", type=float, default=30.0, help="Polymarket REST /book heartbeat seconds (0 disables)")
    pr.set_defaults(func=cmd_record)

    pd = sub.add_parser("daemon", help="matchday daemon")
    pd.add_argument("--pre-minutes", type=float, default=30.0, help="start recording this many minutes before kickoff")
    pd.add_argument("--max-match-hours", type=float, default=3.5, help="hard stop this long after scheduled kickoff")
    pd.add_argument("--lookahead-hours", type=float, default=12.0)
    pd.add_argument("--discovery-interval", type=float, default=300.0)
    pd.add_argument("--exit-when-idle", action="store_true", help="exit when no match is live or upcoming in the lookahead window")
    pd.add_argument("--run-for", type=float, default=None, help="runtime budget in seconds; stop starting new matches once remaining time is below --drain-hours")
    pd.add_argument("--drain-hours", type=float, default=None, help="remaining hours required to start a new match when --run-for is set (default: --max-match-hours)")
    pd.add_argument("--kalshi-interval", type=float, default=1.5)
    pd.add_argument("--espn-interval", type=float, default=15.0)
    pd.add_argument("--snapshot-interval", type=float, default=30.0)
    pd.set_defaults(func=cmd_daemon)
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args.func(args)


if __name__ == "__main__":
    main()

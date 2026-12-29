#!/usr/bin/env python3
"""One-command local Kalshi fetcher for the synced soccer prediction-market dataset.

Kalshi's Developer Agreement restricts redistributing Kalshi API data, so Kalshi
observations are generated locally from the canonical ticker mapping in
public/matches.parquet and are NOT part of the public Hugging Face release.

Usage:
  python scripts/fetch_kalshi.py \
      --matches dataset_v0_1/public/matches.parquet \
      --out dataset_v0_1/local_kalshi/

Optional filters: --months 2026-12  --competitions epl,ucl  --match-ids ...  --limit N
Resumable: each market's trades/candles are cached under cache/kalshi/.
"""
import argparse, json, sys, time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sm_http import ROOT, CACHE, KALSHI, RateLimiter, get_json, write_json_atomic, read_json

WIN_BEFORE_S = 15 * 60
WIN_AFTER_S = 3 * 3600
LIMITER = RateLimiter(0.22)  # ~4.5 req/s across threads; 429s back off automatically

def log(msg):
    line = f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}"
    print(line, flush=True)
    p = ROOT / "logs" / "fetch_kalshi.log"
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a") as f:
        f.write(line + "\n")

def fetch_trades(ticker, lo, hi):
    """Return (trades, sources). Uses the live endpoint and, if empty, the historical archive."""
    cp = CACHE / "kalshi" / "trades" / f"{ticker}_{lo}_{hi}.json"
    if cp.exists():
        d = read_json(cp)
        return d["trades"], d["sources"], True
    trades, sources = {}, []
    for path, label in [("/markets/trades", "live"), ("/historical/trades", "historical")]:
        cursor, pages, n = None, 0, 0
        while pages < 500:
            params = {"ticker": ticker, "min_ts": lo, "max_ts": hi - 1, "limit": 1000}
            if cursor:
                params["cursor"] = cursor
            st, data = get_json(KALSHI + path, params, limiter=LIMITER, log=log)
            if st != 200 or not isinstance(data, dict):
                raise RuntimeError(f"{path} {ticker}: {st} {str(data)[:200]}")
            page = data.get("trades") or []
            for x in page:
                trades[x["trade_id"]] = x
            n += len(page)
            pages += 1
            cursor = data.get("cursor")
            if not cursor or not page:
                break
        sources.append({"endpoint": label, "rows": n, "pages": pages})
        if trades:
            break  # a market lives entirely in one tier
    out = sorted(trades.values(), key=lambda x: x["created_time"])
    write_json_atomic(cp, {"ticker": ticker, "sources": sources, "trades": out})
    return out, sources, False

def fetch_candles(series, ticker, lo, hi):
    cp = CACHE / "kalshi" / "candles" / f"{ticker}_{lo}_{hi}.json"
    if cp.exists():
        return read_json(cp)["candlesticks"], True
    candles = []
    for path in [f"/series/{series}/markets/{ticker}/candlesticks", f"/historical/markets/{ticker}/candlesticks"]:
        st, data = get_json(KALSHI + path, {"start_ts": lo, "end_ts": hi, "period_interval": 1}, limiter=LIMITER, log=log)
        if st == 200 and isinstance(data, dict):
            candles = data.get("candlesticks") or []
            if candles:
                break
        elif st not in (400, 404):
            raise RuntimeError(f"candles {ticker}: {st} {str(data)[:200]}")
    write_json_atomic(cp, {"ticker": ticker, "candlesticks": candles})
    return candles, False

def candle_val(d, key):
    """Live candles use '<key>_dollars'; historical candles use '<key>'. Missing stays null."""
    d = d or {}
    v = d.get(key + "_dollars")
    if v is None:
        v = d.get(key)
    return fnum(v)

def fnum(x):
    try:
        return float(x) if x is not None and x != "" else np.nan
    except (TypeError, ValueError):
        return np.nan

def process_match(m):
    ko = int(pd.Timestamp(m.kickoff_utc).timestamp())
    lo, hi = ko - WIN_BEFORE_S, ko + WIN_AFTER_S
    tickers = json.loads(m.kalshi_market_tickers) if isinstance(m.kalshi_market_tickers, str) else {}
    series = m.kalshi_event_ticker.split("-")[0]
    rows, info = [], {"match_id": m.match_id, "cached": True, "sources": {}}
    for outcome in ("home", "draw", "away"):
        tk = tickers.get(outcome)
        if not tk:
            continue
        trades, sources, cached = fetch_trades(tk, lo, hi)
        info["cached"] &= cached
        info["sources"][outcome] = sources
        for x in trades:
            t = pd.Timestamp(x["created_time"])
            if not (lo <= t.timestamp() < hi):
                continue
            rows.append({
                "match_id": m.match_id, "venue": "kalshi", "observation_type": "trade", "outcome": outcome,
                "contract_id": tk, "timestamp_utc": t, "timestamp_precision": "microsecond",
                "yes_price": fnum(x.get("yes_price_dollars")), "size": fnum(x.get("count_fp")),
                "yes_bid": np.nan, "yes_ask": np.nan, "taker_side": x.get("taker_side"),
                "source_id": x["trade_id"],
            })
        candles, ccached = fetch_candles(series, tk, lo, hi)
        info["cached"] &= ccached
        for x in candles:
            end = x.get("end_period_ts")
            if end is None or not (lo <= end < hi):
                continue
            price = x.get("price") or {}
            rows.append({
                "match_id": m.match_id, "venue": "kalshi", "observation_type": "candle_1m", "outcome": outcome,
                "contract_id": tk, "timestamp_utc": pd.to_datetime(end, unit="s", utc=True),
                "timestamp_precision": "second;candle_end",
                "yes_price": candle_val(price, "close"), "size": fnum(x.get("volume_fp") if x.get("volume_fp") is not None else x.get("volume")),
                "yes_bid": candle_val(x.get("yes_bid"), "close"),
                "yes_ask": candle_val(x.get("yes_ask"), "close"),
                "taker_side": None, "source_id": f"{tk}:{end}",
            })
    return rows, info

OBS_COLS = ["match_id","venue","observation_type","outcome","contract_id","timestamp_utc","timestamp_precision",
            "yes_price","size","yes_bid","yes_ask","taker_side","source_id"]

def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--matches", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--months", default=None, help="comma-separated YYYY-MM kickoff months")
    ap.add_argument("--competitions", default=None, help="comma-separated epl,ucl")
    ap.add_argument("--match-ids", default=None)
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--workers", type=int, default=3)
    return ap.parse_args(argv)

def main(argv=None):
    args = parse_args(argv)

    matches = pd.read_parquet(args.matches)
    sel = matches[matches.kalshi_event_ticker.notna()].copy()
    if args.months:
        sel = sel[sel.kickoff_utc.dt.strftime("%Y-%m").isin(args.months.split(","))]
    if args.competitions:
        sel = sel[sel.competition.isin(args.competitions.split(","))]
    if args.match_ids:
        sel = sel[sel.match_id.isin(args.match_ids.split(","))]
    sel = sel.sort_values("kickoff_utc")
    if args.limit:
        sel = sel.head(args.limit)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    log(f"fetch_kalshi: {len(sel)} matches selected")

    all_rows, failures = [], []
    t0 = time.time()
    with ThreadPoolExecutor(args.workers) as ex:
        futs = {ex.submit(process_match, m): m for m in sel.itertuples(index=False)}
        for i, f in enumerate(as_completed(futs), 1):
            m = futs[f]
            try:
                rows, info = f.result()
                all_rows.extend(rows)
            except Exception as e:
                failures.append({"match_id": m.match_id, "error": repr(e)})
                log(f"FAILED {m.match_id}: {e!r}")
            if i % 10 == 0 or i == len(sel):
                log(f"progress {i}/{len(sel)} elapsed {time.time()-t0:.0f}s")

    obs = pd.DataFrame(all_rows, columns=OBS_COLS)
    if len(obs):
        obs["timestamp_utc"] = pd.to_datetime(obs["timestamp_utc"], utc=True).astype("datetime64[us, UTC]")
    obs_path = out / "kalshi_observations.parquet"
    ok_ids = set(sel.match_id) - {f["match_id"] for f in failures}
    # Accumulate across partial runs: replace matches fetched successfully in this run, keep others.
    if obs_path.exists():
        prev = pd.read_parquet(obs_path)
        prev = prev[~prev.match_id.isin(ok_ids)]
        obs = pd.concat([prev, obs], ignore_index=True)
    obs = obs.sort_values(["match_id", "timestamp_utc", "observation_type", "outcome"], kind="stable").reset_index(drop=True)
    obs.to_parquet(obs_path, index=False)

    # Local cross-venue tables (contain Kalshi data; keep local).
    pub = Path(args.matches).resolve().parent
    events = pd.read_parquet(pub / "match_events.parquet")
    import build_historical as bh
    poly_path = pub / "polymarket_observations.parquet"
    poly = pd.read_parquet(poly_path) if poly_path.exists() else pd.DataFrame(columns=OBS_COLS)
    both = pd.concat([poly[OBS_COLS], obs[OBS_COLS]], ignore_index=True)
    joined = bh.joined_timeline(both, events)
    joined.to_parquet(out / "joined_timeline_with_kalshi.parquet", index=False)
    ew = bh.event_windows(obs, events, "kalshi")
    ew.to_parquet(out / "event_windows_kalshi.parquet", index=False)
    lag = cross_venue_lag(events, poly, obs, matches)
    lag.to_parquet(out / "cross_venue_lag.parquet", index=False)

    fetched = sorted(set(obs.match_id))
    manifest = {
        "generated_at_local": time.strftime("%Y-%m-%d %H:%M:%S %Z"),
        "matches_selected_this_run": int(len(sel)),
        "matches_failed_this_run": failures,
        "matches_with_kalshi_observations_total": len(fetched),
        "kalshi_trades_total": int((obs.observation_type == "trade").sum()),
        "kalshi_candles_total": int((obs.observation_type == "candle_1m").sum()),
        "joined_timeline_with_kalshi_rows": int(len(joined)),
        "event_windows_kalshi_rows": int(len(ew)),
        "cross_venue_lag_rows": int(len(lag)),
        "window": {"before_kickoff_s": WIN_BEFORE_S, "after_kickoff_s": WIN_AFTER_S},
        "redistribution": "LOCAL ONLY. Kalshi Developer Agreement restricts redistribution of Kalshi API data.",
        "elapsed_s": round(time.time() - t0, 1),
    }
    (out / "kalshi_fetch_manifest.json").write_text(json.dumps(manifest, indent=2, default=str))
    (out / "README.md").write_text(
        "# local_kalshi (do not publish)\n\n"
        "Generated by scripts/fetch_kalshi.py from the canonical Kalshi tickers in public/matches.parquet.\n"
        "Contains Kalshi trades and 1-minute candles, a joined timeline with both venues, Kalshi event windows,\n"
        "and cross_venue_lag.parquet. Keep this directory local: Kalshi's Developer Agreement restricts redistribution.\n")
    log("manifest " + json.dumps(manifest, default=str))

def _reaction_time(ev_ts, tt):
    """First trade crossing halfway from the pre-event baseline to the post-event level.

    Baseline: median trade price in [-180s, -45s] before the ESPN event timestamp.
    Post level: median trade price in [+30s, +150s] after it.
    Search: trades in [-45s, +180s].
    """
    base = tt[(tt.timestamp_utc >= ev_ts - pd.Timedelta(seconds=180)) & (tt.timestamp_utc < ev_ts - pd.Timedelta(seconds=45))]
    post = tt[(tt.timestamp_utc >= ev_ts + pd.Timedelta(seconds=30)) & (tt.timestamp_utc < ev_ts + pd.Timedelta(seconds=150))]
    if len(base) < 2 or len(post) < 2:
        return None, np.nan, np.nan, np.nan
    b, p = float(base.yes_price.median()), float(post.yes_price.median())
    move = p - b
    if abs(move) < 0.08:
        return None, b, p, move
    thr = b + 0.5 * move
    s = tt[(tt.timestamp_utc >= ev_ts - pd.Timedelta(seconds=45)) & (tt.timestamp_utc <= ev_ts + pd.Timedelta(seconds=180))]
    hit = s[s.yes_price >= thr] if move > 0 else s[s.yes_price <= thr]
    if hit.empty:
        return None, b, p, move
    return hit.timestamp_utc.iloc[0], b, p, move

def cross_venue_lag(events, poly, kalshi, matches):
    """Per scoring play / red card: reaction times on both venues for the affected team's win contract."""
    info = matches.set_index("match_id")
    rows = []
    pt = poly[poly.observation_type == "trade"]
    kt = kalshi[kalshi.observation_type == "trade"]
    pg = {k: g.sort_values("timestamp_utc", kind="stable") for k, g in pt.groupby(["match_id", "outcome"])}
    kg = {k: g.sort_values("timestamp_utc", kind="stable") for k, g in kt.groupby(["match_id", "outcome"])}
    kmatches = set(kt.match_id)
    ev = events[events.timestamp_utc.notna() & (events.scoring_play | (events.event_type == "red-card"))]
    for _, e in ev.iterrows():
        if e.match_id not in kmatches or e.match_id not in info.index:
            continue
        m = info.loc[e.match_id]
        if e.team == m.home_team:
            outcome = "home"
        elif e.team == m.away_team:
            outcome = "away"
        else:
            continue
        if e.event_type == "red-card":
            # a red card hurts the carded team: measure the opponent's win contract instead
            outcome = "away" if outcome == "home" else "home"
        res = {}
        for venue, groups in (("polymarket", pg), ("kalshi", kg)):
            tt = groups.get((e.match_id, outcome))
            res[venue] = (None, np.nan, np.nan, np.nan) if tt is None else _reaction_time(e.timestamp_utc, tt)
        kr, kb, kp, kmv = res["kalshi"]
        pr, pb, pp_, pmv = res["polymarket"]
        lag = (pr - kr).total_seconds() if (kr is not None and pr is not None) else np.nan
        rows.append({
            "match_id": e.match_id, "competition": m.competition, "event_id": e.event_id,
            "event_type": e.event_type, "clock_display": e.clock_display, "team": e.team,
            "measured_outcome": outcome, "event_timestamp_utc": e.timestamp_utc,
            "kalshi_reaction_utc": kr if kr is not None else pd.NaT,
            "polymarket_reaction_utc": pr if pr is not None else pd.NaT,
            "kalshi_lead_s": lag,
            "kalshi_baseline": kb, "kalshi_post": kp, "kalshi_move": kmv,
            "polymarket_baseline": pb, "polymarket_post": pp_, "polymarket_move": pmv,
            "kalshi_reaction_minus_espn_s": (kr - e.timestamp_utc).total_seconds() if kr is not None else np.nan,
            "polymarket_reaction_minus_espn_s": (pr - e.timestamp_utc).total_seconds() if pr is not None else np.nan,
        })
    df = pd.DataFrame(rows)
    for c in ["event_timestamp_utc", "kalshi_reaction_utc", "polymarket_reaction_utc"]:
        if c in df:
            df[c] = pd.to_datetime(df[c], utc=True).astype("datetime64[us, UTC]")
    return df

if __name__ == "__main__":
    main()


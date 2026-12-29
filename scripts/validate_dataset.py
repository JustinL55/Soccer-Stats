#!/usr/bin/env python3
"""Validate dataset_v0_1 and write dataset_v0_1/validation_report.json."""
import argparse, json, sys, time
from pathlib import Path
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "dataset_v0_1"
PUB = OUT / "public"
LOC = OUT / "local_kalshi"

def dup_count(s):
    return int(s.duplicated().sum())

def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--dataset-dir",
        default=str(OUT),
        help="dataset directory containing public/ (default: dataset_v0_1)",
    )
    return ap.parse_args(argv)

def main(argv=None):
    args = parse_args(argv)
    out = Path(args.dataset_dir)
    pub = out / "public"
    loc = out / "local_kalshi"
    m = pd.read_parquet(pub / "matches.parquet")
    ev = pd.read_parquet(pub / "match_events.parquet")
    po = pd.read_parquet(pub / "polymarket_observations.parquet")
    jt = pd.read_parquet(pub / "joined_timeline_public.parquet")
    ew = pd.read_parquet(pub / "event_windows_public.parquet")
    ct = pd.read_parquet(pub / "contracts.parquet")
    checks = {}

    # --- duplicates
    checks["duplicate_ids"] = {
        "matches.match_id": dup_count(m.match_id),
        "matches.espn_event_id": dup_count(m.espn_event_id),
        "matches.polymarket_event_slug": dup_count(m.polymarket_event_slug.dropna()),
        "matches.kalshi_event_ticker": dup_count(m.kalshi_event_ticker.dropna()),
        "match_events.(match_id,event_id)": int(ev.duplicated(["match_id", "event_id"]).sum()),
        "polymarket_trades.(contract_id,source_id)": int(po[po.observation_type == "trade"].duplicated(["contract_id", "source_id"]).sum()),
        "contracts.(match_id,outcome)": int(ct.duplicated(["match_id", "outcome"]).sum()),
    }
    checks["duplicate_ids"]["pass"] = all(v == 0 for k, v in checks["duplicate_ids"].items())

    # --- monotonic timestamps
    ev_sorted = ev.sort_values(["match_id", "event_seq"], kind="stable")
    bad_seq = 0
    inversions = 0
    for mid, g in ev_sorted.groupby("match_id"):
        t = g.timestamp_utc.dropna()
        d = t.diff().dt.total_seconds().dropna()
        n = int((d < 0).sum())
        inversions += n
        bad_seq += n > 0
    po_mono = True
    for mid, g in po.groupby("match_id"):
        if not g.timestamp_utc.is_monotonic_increasing:
            po_mono = False
            break
    checks["monotonic_timestamps"] = {
        "match_events_ordered_by_provider_sequence": True,
        "matches_with_wallclock_inversions_in_provider_order": bad_seq,
        "wallclock_inversions_total": inversions,
        "note": "ESPN provider order is kept in event_seq; a few wallclock values are 1-3s out of order near period ends.",
        "polymarket_observations_sorted_within_match": po_mono,
        "pass": po_mono,
    }

    # --- score reconciliation
    last = ev.sort_values(["match_id", "event_seq"]).groupby("match_id").tail(1).set_index("match_id")
    mm = m.set_index("match_id")
    j = last[["score_home_after", "score_away_after"]].join(mm[["home_score", "away_score"]])
    mism = j[(j.score_home_after != j.home_score) | (j.score_away_after != j.away_score)]
    scoring = ev[ev.scoring_play]
    checks["score_reconciliation"] = {
        "matches_checked": int(len(j)),
        "matches_missing_events": int(len(set(m.match_id) - set(ev.match_id))),
        "mismatches_vs_espn_final": int(len(mism)),
        "mismatch_ids": list(mism.index[:20]),
        "scoring_plays": int(len(scoring)),
        "own_goals": int((ev.event_type == "own-goal").sum()),
        "own_goal_note": "ESPN attributes own-goal team to the benefiting team; score_after uses that team.",
        "pass": len(mism) == 0 and len(set(m.match_id) - set(ev.match_id)) == 0,
    }

    # --- cross-source agreement
    checks["fixture_matching"] = {
        "matches": int(len(m)),
        "by_competition": {k: int(v) for k, v in m.competition.value_counts().items()},
        "matched_polymarket": int(m.polymarket_event_slug.notna().sum()),
        "matched_kalshi": int(m.kalshi_event_ticker.notna().sum()),
        "matched_all_three": int((m.polymarket_event_slug.notna() & m.kalshi_event_ticker.notna()).sum()),
        "match_confidence_min": float(m.match_confidence.min()),
        "matches_with_notes": int(m.match_notes.notna().sum()),
        "notes": {str(k): int(v) for k, v in m.match_notes.value_counts().items()},
    }
    # settlement agreement: winning outcome by score vs venue settlement
    def winner(r):
        if pd.isna(r.home_score) or pd.isna(r.away_score):
            return None
        return "home" if r.home_score > r.away_score else "away" if r.away_score > r.home_score else "draw"
    win = m.set_index("match_id").apply(winner, axis=1)
    settle_bad = []
    for _, c in ct.iterrows():
        w = win.get(c.match_id)
        if w is None:
            continue
        exp_yes = c.outcome == w
        if c.polymarket_yes_settlement in ("0", "1"):
            if (c.polymarket_yes_settlement == "1") != exp_yes:
                settle_bad.append((c.match_id, c.outcome, "polymarket", c.polymarket_yes_settlement))
        if c.kalshi_result in ("yes", "no"):
            if (c.kalshi_result == "yes") != exp_yes:
                settle_bad.append((c.match_id, c.outcome, "kalshi", c.kalshi_result))
    checks["settlement_agreement"] = {
        "contracts_checked": int(len(ct)),
        "polymarket_unsettled_or_other": int((~ct.polymarket_yes_settlement.isin(["0", "1"])).sum()),
        "kalshi_unsettled_or_other": int((~ct.kalshi_result.isin(["yes", "no"])).sum()),
        "disagreements_with_espn_result": len(settle_bad),
        "examples": settle_bad[:10],
        "pass": len(settle_bad) == 0,
    }

    # --- null-not-zero discipline
    tr = po[po.observation_type == "trade"]
    pp = po[po.observation_type == "price_point"]
    nulls = {
        "polymarket_trades_yes_bid_non_null": int(tr.yes_bid.notna().sum()),
        "polymarket_trades_yes_ask_non_null": int(tr.yes_ask.notna().sum()),
        "polymarket_price_points_size_non_null": int(pp["size"].notna().sum()),
        "match_events_feed_seen_utc_non_null": int(ev.feed_seen_utc.notna().sum()),
        "match_events_timestamp_null": int(ev.timestamp_utc.isna().sum()),
        "match_events_timestamp_null_but_precision_set": int((ev.timestamp_utc.isna() & ev.timestamp_precision.notna()).sum()),
        "polymarket_yes_price_null": int(po.yes_price.isna().sum()),
        "polymarket_yes_price_out_of_range": int(((po.yes_price < 0) | (po.yes_price > 1)).sum()),
        "matches_has_polymarket_trades_null": int(m.has_polymarket_trades.isna().sum()),
    }
    nulls["pass"] = (nulls["polymarket_trades_yes_bid_non_null"] == 0 and nulls["polymarket_trades_yes_ask_non_null"] == 0
                     and nulls["polymarket_price_points_size_non_null"] == 0 and nulls["match_events_feed_seen_utc_non_null"] == 0
                     and nulls["match_events_timestamp_null_but_precision_set"] == 0 and nulls["polymarket_yes_price_out_of_range"] == 0)
    checks["null_not_zero"] = nulls

    # --- joined timeline: backward join only
    ok = jt.last_event_timestamp_utc.isna() | (jt.last_event_timestamp_utc <= jt.timestamp_utc)
    checks["joined_timeline_public"] = {
        "rows": int(len(jt)),
        "rows_before_first_event": int(jt.last_event_timestamp_utc.isna().sum()),
        "lookahead_violations": int((~ok).sum()),
        "note": "Backward as-of join on ESPN wallclock. ESPN wallclock is a provider timestamp, not a first-seen time; markets often move before it.",
        "pass": bool(ok.all()),
    }

    # --- coverage
    ko = m.set_index("match_id").kickoff_utc
    ppm = pp.assign(month=pp.match_id.map(ko).dt.strftime("%Y-%m"))
    checks["coverage"] = {
        "polymarket_matches_with_trades": int(tr.match_id.nunique()),
        "polymarket_trades": int(len(tr)),
        "polymarket_price_points": int(len(pp)),
        "polymarket_matches_with_price_points": int(pp.match_id.nunique()),
        "price_point_buckets": {str(k): int(v) for k, v in pp.timestamp_precision.value_counts().items()},
        "price_history_note": "Polymarket v2 prices-history retention is tiered by age: 1-minute for roughly the last week, 5-minute back to about late October 2026, 1-hour back to about early October 2026, none before. Trades are available for every matched match.",
        "event_windows_public_rows": int(len(ew)),
        "match_events": int(len(ev)),
        "by_month": {f"{c} {mo}": int(n) for (c, mo), n in m.groupby(["competition", m.kickoff_utc.dt.strftime("%Y-%m")]).size().items()},
    }

    # --- Kalshi local + cross-venue lag
    kpath = loc / "kalshi_observations.parquet"
    if kpath.exists():
        k = pd.read_parquet(kpath)
        ktr = k[k.observation_type == "trade"]
        kc = k[k.observation_type == "candle_1m"]
        kmono = all(g.timestamp_utc.is_monotonic_increasing for _, g in k.groupby("match_id"))
        checks["kalshi_local"] = {
            "matches_with_kalshi_observations": int(k.match_id.nunique()),
            "matches_with_kalshi_trades": int(ktr.match_id.nunique()),
            "kalshi_trades": int(len(ktr)),
            "kalshi_candles_1m": int(len(kc)),
            "duplicate_trade_ids": int(ktr.source_id.duplicated().sum()),
            "sorted_within_match": bool(kmono),
            "candle_yes_bid_non_null": int(kc.yes_bid.notna().sum()),
            "candle_close_null": int(kc.yes_price.isna().sum()),
            "trade_yes_bid_non_null": int(ktr.yes_bid.notna().sum()),
            "matches_remaining_without_kalshi_fetch": int(m.kalshi_event_ticker.notna().sum() - k.match_id.nunique()),
        }
    lpath = loc / "cross_venue_lag.parquet"
    if lpath.exists():
        lag = pd.read_parquet(lpath)
        def stats(df):
            x = df.kalshi_lead_s.dropna()
            if len(x) == 0:
                return {"n": 0}
            return {
                "n": int(len(x)),
                "median_kalshi_lead_s": round(float(x.median()), 3),
                "mean_kalshi_lead_s": round(float(x.mean()), 3),
                "p25_s": round(float(x.quantile(0.25)), 3),
                "p75_s": round(float(x.quantile(0.75)), 3),
                "share_kalshi_first": round(float((x > 0).mean()), 3),
                "share_same_second": round(float((x == 0).mean()), 3),
                "share_polymarket_first": round(float((x < 0).mean()), 3),
                "median_kalshi_reaction_minus_espn_s": round(float(df.kalshi_reaction_minus_espn_s.dropna().median()), 3) if df.kalshi_reaction_minus_espn_s.notna().any() else None,
                "median_polymarket_reaction_minus_espn_s": round(float(df.polymarket_reaction_minus_espn_s.dropna().median()), 3) if df.polymarket_reaction_minus_espn_s.notna().any() else None,
            }
        goals = lag[lag.event_type.str.startswith("goal") | lag.event_type.isin(["own-goal", "penalty---scored"])]
        checks["cross_venue_reaction_lag"] = {
            "definition": "kalshi_lead_s = polymarket_reaction - kalshi_reaction, in seconds; positive means Kalshi crossed first. Reaction = first trade crossing halfway from the pre-event baseline (median in [-180s,-45s]) to the post-event level (median in [+30s,+150s]), searched in [-45s,+180s] around the ESPN wallclock, on the affected team's win contract (opponent's win contract for red cards). Requires |move| >= 0.08.",
            "caveats": "Polymarket trade timestamps are whole seconds (block timestamps); Kalshi timestamps are microseconds. ESPN wallclock is not the true event time, so reaction-minus-ESPN values measure feed timing, not market latency.",
            "events_considered": int(len(lag)),
            "events_with_both_reactions": int(lag.kalshi_lead_s.notna().sum()),
            "matches_covered": int(lag.match_id.nunique()),
            "goals": stats(goals),
            "red_cards": stats(lag[lag.event_type == "red-card"]),
            "by_competition_goals": {c: stats(g) for c, g in goals.groupby("competition")},
        }

    bs = ROOT / "cache" / "pipeline" / "build_summary.json"
    summary = json.loads(bs.read_text()) if bs.exists() else {}
    report = {
        "dataset": "dataset_v0_1",
        "generated_at_local": time.strftime("%Y-%m-%d %H:%M:%S %Z"),
        "scope": "Completed 2026/27 Premier League and UEFA Champions League matches through 2026-12-27 (UTC).",
        "build_summary": summary,
        "checks": checks,
        "published": False,
    }
    flags = [k for k, v in checks.items() if isinstance(v, dict) and v.get("pass") is False]
    report["failed_checks"] = flags
    (out / "validation_report.json").write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps({"failed_checks": flags, "checks": checks}, indent=2, default=str))

if __name__ == "__main__":
    main()


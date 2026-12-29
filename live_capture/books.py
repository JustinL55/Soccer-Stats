"""Order-book state and row builders for Polymarket (WebSocket) and Kalshi (public REST)."""
from __future__ import annotations

import json

from lc_common import ms_to_iso, to_float

DEPTH_LEVELS = 5


class Book:
    """Price -> size maps for bids and asks of one outcome token."""

    def __init__(self):
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.last_price: float | None = None
        self.initialized = False

    def load_snapshot(self, bids, asks):
        self.bids = {}
        self.asks = {}
        for lvl in bids or []:
            p, s = to_float(lvl.get("price")), to_float(lvl.get("size"))
            if p is not None and s:
                self.bids[p] = s
        for lvl in asks or []:
            p, s = to_float(lvl.get("price")), to_float(lvl.get("size"))
            if p is not None and s:
                self.asks[p] = s
        self.initialized = True

    def apply_level(self, side: str, price, size):
        p, s = to_float(price), to_float(size)
        if p is None:
            return
        book = self.bids if str(side).upper() == "BUY" else self.asks
        if not s:
            book.pop(p, None)
        else:
            book[p] = s

    def top(self):
        bb = max(self.bids) if self.bids else None
        ba = min(self.asks) if self.asks else None
        return (bb, self.bids.get(bb) if bb is not None else None,
                ba, self.asks.get(ba) if ba is not None else None)

    def depth(self, n=DEPTH_LEVELS):
        bids = [[p, self.bids[p]] for p in sorted(self.bids, reverse=True)[:n]]
        asks = [[p, self.asks[p]] for p in sorted(self.asks)[:n]]
        return json.dumps({"bids": bids, "asks": asks})

    def totals(self):
        return len(self.bids), len(self.asks), round(sum(self.bids.values()), 4), round(sum(self.asks.values()), 4)


class PolymarketState:
    """Tracks YES-token books for one match and turns WS messages into rows."""

    def __init__(self, match: dict):
        self.match = match
        self.token_outcome = {}
        for outcome, t in (match.get("polymarket") or {}).items():
            if t.get("yes_token"):
                self.token_outcome[str(t["yes_token"])] = outcome
        self.books = {tok: Book() for tok in self.token_outcome}
        self.counts: dict[str, int] = {}

    def _row(self, tok, event_type, feed_seen_utc, venue_ts, seq=None, trade=None):
        b = self.books[tok]
        bb, bbs, ba, bas = b.top()
        nb, na, tb, ta = b.totals()
        m = self.match
        lat = None
        if venue_ts:
            try:
                from lc_common import parse_utc
                lat = round((parse_utc(feed_seen_utc) - parse_utc(venue_ts)).total_seconds() * 1000.0, 1)
            except Exception:
                lat = None
        return {
            "feed_seen_utc": feed_seen_utc,
            "venue_ts_utc": venue_ts,
            "feed_latency_ms": lat,
            "match_id": m["match_id"],
            "league": m["league"],
            "espn_event_id": m["espn_event_id"],
            "polymarket_event_slug": m.get("polymarket_event_slug"),
            "outcome": self.token_outcome[tok],
            "asset_id": tok,
            "event_type": event_type,
            "seq": seq,
            "yes_bid": bb,
            "yes_bid_size": bbs,
            "yes_ask": ba,
            "yes_ask_size": bas,
            "mid": round((bb + ba) / 2, 6) if bb is not None and ba is not None else None,
            "spread": round(ba - bb, 6) if bb is not None and ba is not None else None,
            "last_price": b.last_price,
            "trade_price": trade.get("price") if trade else None,
            "trade_size": trade.get("size") if trade else None,
            "trade_side": trade.get("side") if trade else None,
            "bid_levels": nb,
            "ask_levels": na,
            "bid_depth_total": tb,
            "ask_depth_total": ta,
            "depth_top5_json": b.depth(),
            "source": "polymarket_clob_ws",
        }

    def handle(self, msg, feed_seen_utc: str) -> list[dict]:
        """Process one decoded WS message (dict). Returns rows for tracked YES tokens."""
        if not isinstance(msg, dict):
            return []
        et = msg.get("event_type")
        self.counts[et or "unknown"] = self.counts.get(et or "unknown", 0) + 1
        rows = []
        if et == "book":
            tok = str(msg.get("asset_id"))
            if tok in self.books:
                b = self.books[tok]
                b.load_snapshot(msg.get("bids"), msg.get("asks"))
                lp = to_float(msg.get("last_trade_price"))
                if lp is not None:
                    b.last_price = lp
                rows.append(self._row(tok, "book", feed_seen_utc, ms_to_iso(msg.get("timestamp")), msg.get("seq")))
        elif et == "price_change":
            venue_ts = ms_to_iso(msg.get("timestamp"))
            touched = {}
            for ch in msg.get("price_changes") or []:
                tok = str(ch.get("asset_id"))
                if tok in self.books:
                    self.books[tok].apply_level(ch.get("side"), ch.get("price"), ch.get("size"))
                    touched[tok] = ch.get("seq")
            for tok, seq in touched.items():
                rows.append(self._row(tok, "price_change", feed_seen_utc, venue_ts, seq))
        elif et == "last_trade_price":
            tok = str(msg.get("asset_id"))
            if tok in self.books:
                price = to_float(msg.get("price"))
                self.books[tok].last_price = price
                trade = {"price": price, "size": to_float(msg.get("size")), "side": msg.get("side")}
                rows.append(self._row(tok, "last_trade_price", feed_seen_utc, ms_to_iso(msg.get("timestamp")), None, trade))
        elif et == "best_bid_ask":
            tok = str(msg.get("asset_id"))
            if tok in self.books:
                rows.append(self._row(tok, "best_bid_ask", feed_seen_utc, ms_to_iso(msg.get("timestamp"))))
        elif et == "tick_size_change":
            tok = str(msg.get("asset_id"))
            if tok in self.books:
                rows.append(self._row(tok, "tick_size_change", feed_seen_utc, ms_to_iso(msg.get("timestamp"))))
        return rows


def kalshi_book_row(match: dict, outcome: str, ticker: str, payload: dict, feed_seen_utc: str,
                    request_started_utc: str, latency_ms: float | None, http_status: int | None,
                    market_info: dict | None = None) -> dict:
    """Build one Kalshi orderbook snapshot row from GET /markets/{ticker}/orderbook.

    Kalshi returns resting bids only: yes_dollars = YES bids, no_dollars = NO bids.
    Best YES bid = highest YES bid; best YES ask = 1 - highest NO bid.
    """
    ob = (payload or {}).get("orderbook_fp") or (payload or {}).get("orderbook") or {}
    yes = ob.get("yes_dollars") if "yes_dollars" in ob else ob.get("yes")
    no = ob.get("no_dollars") if "no_dollars" in ob else ob.get("no")

    def levels(raw, cents=False):
        out = []
        for lvl in raw or []:
            if isinstance(lvl, dict):
                p, s = to_float(lvl.get("price")), to_float(lvl.get("size"))
            else:
                p, s = to_float(lvl[0]), to_float(lvl[1])
            if p is None:
                continue
            if cents or p > 1.0:
                p = p / 100.0
            out.append((round(p, 4), s or 0.0))
        return out

    cents = "yes_dollars" not in ob and "no_dollars" not in ob
    yl, nl = levels(yes, cents), levels(no, cents)
    yb = max(yl, key=lambda x: x[0]) if yl else None
    nb = max(nl, key=lambda x: x[0]) if nl else None
    yes_bid = yb[0] if yb else None
    yes_bid_size = yb[1] if yb else None
    yes_ask = round(1.0 - nb[0], 4) if nb else None
    yes_ask_size = nb[1] if nb else None
    depth = {
        "yes_bids": [[p, s] for p, s in sorted(yl, reverse=True)[:DEPTH_LEVELS]],
        "yes_asks": [[round(1.0 - p, 4), s] for p, s in sorted(nl, reverse=True)[:DEPTH_LEVELS]],
    }
    mi = market_info or {}
    return {
        "feed_seen_utc": feed_seen_utc,
        "request_started_utc": request_started_utc,
        "request_latency_ms": round(latency_ms, 1) if latency_ms is not None else None,
        "http_status": http_status,
        "match_id": match["match_id"],
        "league": match["league"],
        "espn_event_id": match["espn_event_id"],
        "kalshi_event_ticker": match.get("kalshi_event_ticker"),
        "outcome": outcome,
        "market_ticker": ticker,
        "yes_bid": yes_bid,
        "yes_bid_size": yes_bid_size,
        "yes_ask": yes_ask,
        "yes_ask_size": yes_ask_size,
        "mid": round((yes_bid + yes_ask) / 2, 6) if yes_bid is not None and yes_ask is not None else None,
        "spread": round(yes_ask - yes_bid, 6) if yes_bid is not None and yes_ask is not None else None,
        "last_price": to_float(mi.get("last_price_dollars")),
        "yes_bid_levels": len(yl),
        "no_bid_levels": len(nl),
        "yes_bid_depth_total": round(sum(s for _, s in yl), 4),
        "no_bid_depth_total": round(sum(s for _, s in nl), 4),
        "depth_top5_json": json.dumps(depth),
        "depth_full_json": json.dumps({"yes_bids": sorted(yl, reverse=True), "no_bids": sorted(nl, reverse=True)}),
        "source": "kalshi_rest_orderbook",
    }

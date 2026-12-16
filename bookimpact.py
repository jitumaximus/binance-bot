"""
ORDER-BOOK IMPACT CHECK (16 Dec 2026), shared by every crypto paper book (FUNDING FLUSH, 4H BREADTH BREAKOUT, future
books). PAPER ONLY: it reads the public order book, never sends an order. It changes no entry or exit rule; it only
makes paper fills more honest and logs how much of the book a fill would have taken.

book_impact(req, symbol, side, notional): ONE /fapi/v1/depth?symbol=SYM&limit=50 call, at fill time only.
  side "sell" (short entry / long exit) walks the BIDS, "buy" (long entry / short exit) walks the ASKS.
  Returns avg fill for the whole notional as a market order, its slippage % vs the best price, the % of the visible
  50-level book on that side it consumes, the slippage % at 10x the notional, and "exceeds_book" when the notional is
  bigger than the visible book (the rest is priced at the last visible level).
Paper fill = the WORSE of the book's assumed fill (its fixed slippage) and the book-impact price; "slip_used" says
  which one ("assumed" / "book"; "assumed (no book)" when the depth call failed). Stops: the worse of the assumed stop
  fill and max(stop, book price) for a buy (min for a sell).
Per-day stats (New York date, like the day summary): state.json "book_impact" {book: {date: {n, sum, worst}}}; each
book sends its own day line (average and worst book slippage) to Telegram when the New York day ends.
"""
import logging
from datetime import datetime
from zoneinfo import ZoneInfo

log = logging.getLogger("bot")
NY = ZoneInfo("America/New_York")
FIELDS = ("book_slip_pct", "book_share_pct", "slip_10x_pct", "exceeds_book", "slip_used")


def walk(levels, notional):
    """levels [(price, qty)] best first; notional in USDT -> (avg price, share of the visible book 0..1, exceeds).
    What the visible book can't hold is priced at its last level."""
    levels = [(float(p), float(q)) for p, q in levels if float(q) > 0]
    if not levels or notional <= 0:
        return None, None, None
    total = sum(p * q for p, q in levels)
    left, cost, qty = notional, 0.0, 0.0
    for p, q in levels:
        take = min(left, p * q)
        cost += take
        qty += take / p
        left -= take
        if left <= 1e-12:
            break
    if left > 1e-12:
        p = levels[-1][0]
        cost += left
        qty += left / p
    return cost / qty, min(1.0, notional / total) if total else None, notional > total


def impact_from_depth(depth, side, notional):
    """depth {"bids": [[p, q]...], "asks": ...} -> the impact dict (None without a book)"""
    levels = (depth or {}).get("bids" if side == "sell" else "asks") or []
    avg, share, exceeds = walk(levels, notional)
    if avg is None:
        return None
    best = float(levels[0][0])
    avg10, _, _ = walk(levels, notional * 10)
    sgn = 1 if side == "buy" else -1                       # slippage is always >= 0: a buy pays up, a sell gets less
    pos = lambda v: max(0.0, round(v, 4)) + 0.0  # noqa: E731   (float noise at the best level: never -0.000)
    return {"side": side, "notional": notional, "best": best, "avg": avg,
            "book_slip_pct": pos((avg / best - 1) * 100 * sgn),
            "book_share_pct": round(share * 100, 2) if share is not None else None,
            "slip_10x_pct": pos((avg10 / best - 1) * 100 * sgn), "exceeds_book": bool(exceeds)}


def book_impact(req, symbol, side, notional):
    """req(path, params) -> JSON (the bot's public data client). One depth call. None on any error."""
    try:
        d = req("/fapi/v1/depth", {"symbol": symbol, "limit": 50})
        return impact_from_depth(d, side, notional)
    except Exception as ex:  # noqa: BLE001
        log.warning("book impact %s: %s", symbol, ex)
        return None


def worse(side, a, b):
    """the worse fill of two prices for this side (a buy: the higher, a sell: the lower)"""
    return max(a, b) if side == "buy" else min(a, b)


def choose(side, assumed, imp, stop=None):
    """(fill, impact dict with slip_used). assumed: the book's own fill (fixed slippage, or its stop fill).
    stop: for a stop exit, the book price counts as max(stop, book) for a buy / min for a sell."""
    if not imp:
        return assumed, {"book_slip_pct": None, "book_share_pct": None, "slip_10x_pct": None, "exceeds_book": None,
                         "slip_used": "assumed (no book)"}
    bp = imp["avg"] if stop is None else worse(side, stop, imp["avg"])
    fill = worse(side, assumed, bp)
    out = {k: imp[k] for k in FIELDS[:4]}
    out["slip_used"] = "book" if fill != assumed else "assumed"
    return fill, out


def line(x):
    """the short Telegram line"""
    if not x or x.get("book_slip_pct") is None:
        return "book impact: no order book (assumed slippage used)"
    return (f"book impact: slip {x['book_slip_pct']:.3f}%, {x['book_share_pct']:.1f}% of book, 10x: "
            f"{x['slip_10x_pct']:.3f}%" + (" (EXCEEDS the visible book)" if x.get("exceeds_book") else "")
            + f" | fill: {x['slip_used']}")


def text(x):
    """for the trades.csv setup text and the CSV columns"""
    if not x:
        return ""
    return (f"slip {x.get('book_slip_pct')}%, {x.get('book_share_pct')}% of book, 10x {x.get('slip_10x_pct')}%, "
            f"exceeds {x.get('exceeds_book')}, used {x.get('slip_used')}")


def cols(prefix, x):
    """{prefix + field: value} for a CSV row"""
    x = x or {}
    return {prefix + k: ("" if x.get(k) is None else x.get(k)) for k in FIELDS}


def record(state, book, x, ts):
    """add one fill's book slippage to the book's New York day stats (kept 10 days)"""
    if not x or x.get("book_slip_pct") is None:
        return
    day = datetime.fromtimestamp(ts, NY).strftime("%Y-%m-%d")
    allb = state.setdefault("book_impact", {})
    d = allb.setdefault(book, {})
    s = d.setdefault(day, {"n": 0, "sum": 0.0, "worst": 0.0})
    s["n"] += 1
    s["sum"] = round(s["sum"] + x["book_slip_pct"], 6)
    s["worst"] = max(s["worst"], x["book_slip_pct"])
    for k in sorted(d)[:-10]:
        del d[k]


def summary_due(state, book, now):
    """the New York day to report once that day has ended (None if already sent / nothing new). The first call only
    remembers today."""
    today = datetime.fromtimestamp(now, NY).strftime("%Y-%m-%d")
    sent = state.setdefault("book_impact_sent", {})
    last = sent.get(book)
    if last == today:
        return None
    sent[book] = today
    return last


def day_line(state, book, day):
    s = ((state.get("book_impact") or {}).get(book) or {}).get(day)
    if not s or not s.get("n"):
        return f"{book}: book slippage - no fills"
    return (f"{book}: book slippage avg {s['sum'] / s['n']:.3f}%, worst {s['worst']:.3f}% "
            f"({s['n']} fill{'s' if s['n'] != 1 else ''})")

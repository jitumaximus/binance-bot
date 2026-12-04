"""
4H RETRACE LONG / 4H RETRACE SHORT on Binance USDT-M perpetuals (28 Nov 2026). Since 1 Dec 2026 each has its own
$100 book again, "4H RETRACE LONG" / "4H RETRACE SHORT" (29 Nov - 1 Dec 2026 they traded inside the shared LONG BOOK /
SHORT BOOK, now retired as "LONG BOOK (v1)" / "SHORT BOOK (v1)"): 15x isolated (RETRACE_LEVERAGE), up to
RETRACE_MAX_OPEN (3) trades at a time per book (2 Dec 2026: each entry uses ALL free margin; a 2nd / 3rd trade only
from the leftover of an entry cut by the price-impact limit), a coin at most once per book. Stablecoins and pegged
tokens are never armed (EXCLUDE_PEGGED by name, MIN_AVG_BODY_PCT by behaviour). PAPER ONLY (refuses live, like
rsi1h.py; the exchange-side STOP_MARKET for live is not wired yet). Started by bot.py when RETRACE_ENABLED=1 (default)
in paper mode on EXCHANGE=binance.

UNIVERSE  the 1H RSI books' universe (TRADING USDT perps, 24h quote volume >= $500k, refreshed hourly).
SETUP     each coin's own closed 4h candles (Binance 4h, UTC-aligned; checked RETRACE_CHECK_DELAY_SEC, 8 s, after
          each 4h close, in background threads): |body| > RETRACE_BIG_X (2) x the average |body| of the previous 24 4h
          candles, and |body| >= RETRACE_BODY_SHARE (80%) of the candle's high-low range. Green -> 4H RETRACE LONG,
          red -> 4H RETRACE SHORT. mid = (high + low) / 2, wicks included. Events 4H_SETUP and 4H_ARMED.
ENTRY     within RETRACE_WINDOW_H (24 h) after that candle closes: when the last trade price comes back to the mid
          (long: at/below it; short: at/above it; watched every RETRACE_POLL_SEC, 3 s, while something is armed, also
          while the book is full or the bot is paused; "full" = RETRACE_MAX_OPEN trades open or no margin left to trade:
          no leftover, or it is below MIN_TRADE_MARGIN_PCT 25% of the book), capped IOC limit entry through the bot's executor, ONLY while
          the price is within RETRACE_ENTRY_CAP_PCT (0.1%) of the mid on either side: mid x 0.999 <= price <= mid x
          1.001 (28 Nov 2026; before, a long could fill any distance below the mid). Beyond that, or the mid trading
          while the book is full: 4H_CANCEL "price past the cap / level traded while the book was full: no late
          entry", and a candidates.csv row (taken=no, reason, level, LTP, distance %). The size is limited by the
          order book (largest size whose average fill stays within MAX_IMPACT_PCT, 0.05%, of the best price), the IOC
          children never go beyond the band's far edge. One entry per setup candle; a setup
          that could not be entered (no fill within the cap, book full, too small, ...) is retried at most every 60 s
          until it expires (4H_CANCEL "expired"). After a restart, a setup whose mid already traded while it was not
          watched is cancelled (no late entry).
STOP      (4 Dec 2026) fixed RETRACE_STOP_PCT (2%) from the entry for the whole trade, 1R = that distance fixed at
          entry; breakeven at RETRACE_BE_R (2R), from RETRACE_TRAIL_START_R (3R) the stop trails in whole R 1R behind.
          The 15m entry-candle step below (30 Nov - 4 Dec 2026) only runs with RETRACE_15M_STOP=1 (default 0); it set
          1R to entry -> the 15m stop, which could be ~0 (a +1307R BTC exit on 2 Dec): r_multiple now always uses
          t["r_entry"], the R fixed at entry.
          (30 Nov - 4 Dec 2026, RETRACE_15M_STOP=1) RETRACE_STOP_PCT (2%) from the entry until the 15m candle (UTC quarter-hour) holding the entry
          closes; then 1 tick below that candle's low (long) / above its high (short), unless that is further than 2%
          (then the 2% stop stays). Never further than 2%. 1R = entry -> that stop (fixed at the 15m close). Event
          STOP_SET. Before 30 Nov: fixed 2% (29 Nov) / 1.5% (28 Nov), 1R = that distance.
          Breakeven at RETRACE_BE_R (2R); from RETRACE_TRAIL_START_R (3R) the stop trails at (floor(best R) - 1) x R.
          No target. Exits at market (paper: checked on 1-minute candles, like the 1H RSI books).
SIZE      (2 Dec 2026, back to the rule before 1 Dec) size = min(free margin x 15, the price-impact limit: average
          fill within 0.05% of the best price); liquidation beyond the stop. A 2nd / 3rd trade only while the previous
          entry was cut by the impact limit, with its leftover margin (rsi1h.avail_margin / record_leftover); margin
          below MIN_TRADE_MARGIN_PCT (25%) of the book's balance is too small. Simultaneous setups: highest 24h quote
          volume first. (1 Dec - 2 Dec 2026: margin = min(free, equity / 3) per trade, no leftover rule.)
PEGGED    (2 Dec 2026) never armed: base assets in EXCLUDE_PEGGED or starting / ending with "USD" (dropped from the
          universe, listed once per day and at startup: 4H_EXCLUDED), and setups whose 24 previous 4h candles have an
          average body below MIN_AVG_BODY_PCT (0.3%) of the setup candle's close (4H_SKIP "pegged / too quiet").
"""
import csv
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from zoneinfo import ZoneInfo

import rsi1h as R

log = logging.getLogger("bot")
IST = ZoneInfo("Asia/Kolkata")
# 1 Dec 2026: one book per side again (the shared LONG BOOK / SHORT BOOK of 29 Nov are retired as "(v1)"; the books of
# 28 Nov as "4H RETRACE LONG (v2)" / "4H RETRACE SHORT (v2)")
LONG_BOOK, SHORT_BOOK = "4H RETRACE LONG", "4H RETRACE SHORT"
BOOKS = (LONG_BOOK, SHORT_BOOK)
SHARED_LONG, SHARED_SHORT = "LONG BOOK", "SHORT BOOK"      # the retired shared books (breakout1h.py, BO1H_ENABLED=0)
STRATS = {"long": "4H RETRACE LONG", "short": "4H RETRACE SHORT"}
FULL = "mid traded while the book was full: no late entry"
P4H, P15M = 14400, 900
STOP_DELAY = 5                      # seconds after the 15m close before its candle is read
N_AVG = 24
N_CANDLES = 40                      # 24 for the average + up to 6 setup candles still inside the 24 h window (+ spare)


def book_of(side):
    return LONG_BOOK if side == "long" else SHORT_BOOK


def strat_of(side):
    return STRATS[side]


def shared_cfg(c, f):
    """The two shared books' rules (29 Nov - 1 Dec 2026), kept for breakout1h.py (off since 1 Dec, BO1H_ENABLED=0)."""
    c.update(start_balance=f("SHARED_START_BALANCE", 100), leverage=f("SHARED_LEVERAGE", 15),
             max_open=int(f("SHARED_MAX_OPEN", 2)))     # one trade, plus one for an impact-capped entry's leftover
    return c


DEFAULT_PEGGED = "USDC,FDUSD,TUSD,USDP,DAI,USDE,USDS,PYUSD,USD1,RLUSD,BFUSD,EUR,EURI,AEUR,PAXG,XAUT"


def book_cfg(c, f):
    """The 4H RETRACE books' rules (1 Dec 2026; sizing back to all free margin + leftover on 2 Dec 2026)."""
    c.update(start_balance=f("RETRACE_START_BALANCE", 100), leverage=f("RETRACE_LEVERAGE", 15),
             max_open=int(f("RETRACE_MAX_OPEN", 3)))
    return c


def base_asset(sym):
    return sym[:-4] if sym.endswith("USDT") else sym


def is_pegged(sym, names):
    """Stablecoin / pegged token by name: base asset in the list, or starting / ending with "USD"."""
    base = base_asset(sym).upper()
    return base in names or base.startswith("USD") or base.endswith("USD")


def too_quiet(avg_body, price, min_pct):
    """Average 4h body of the previous 24 candles below min_pct of the price: pegged / too quiet."""
    return price > 0 and avg_body / price < min_pct


def load_cfg(env=None):
    e = os.environ if env is None else env
    c = R.load_cfg(env)

    def f(k, d):
        try:
            return float(e.get(k, d))
        except (TypeError, ValueError):
            return float(d)
    c.update(enabled=str(e.get("RETRACE_ENABLED", "1")).strip().lower() in ("1", "true", "yes", "on"),
             big_x=f("RETRACE_BIG_X", 2),
             body_share=f("RETRACE_BODY_SHARE", 0.8), window_h=f("RETRACE_WINDOW_H", 24),
             stop_pct=f("RETRACE_STOP_PCT", 0.02), entry_cap_pct=f("RETRACE_ENTRY_CAP_PCT", 0.001),
             be_r=f("RETRACE_BE_R", 2), trail_start_r=f("RETRACE_TRAIL_START_R", 3),
             check_delay=f("RETRACE_CHECK_DELAY_SEC", 8), poll_sec=f("RETRACE_POLL_SEC", 3),
             fetch_workers=int(f("RETRACE_FETCH_WORKERS", 4)), retry_sec=f("RETRACE_RETRY_SEC", 60),
             stop_15m=str(e.get("RETRACE_15M_STOP", "0")).strip().lower() in ("1", "true", "yes", "on"),
             min_avg_body_pct=f("MIN_AVG_BODY_PCT", 0.003),
             exclude_pegged=frozenset(x.strip().upper() for x in str(e.get("EXCLUDE_PEGGED", DEFAULT_PEGGED)).split(",")
                                      if x.strip()))
    return book_cfg(c, f)


# ---------------- pure rules (unit-tested, also used by the dry run) ----------------
def setup_at(c4, i, big_x=2.0, body_share=0.8, n_avg=N_AVG):
    """The setup of closed 4h candle c4[i], or None. Needs n_avg candles before it."""
    if i < n_avg:
        return None
    c = c4[i]
    body = c["close"] - c["open"]
    rng = c["high"] - c["low"]
    if rng <= 0 or body == 0:
        return None
    avg = sum(abs(x["close"] - x["open"]) for x in c4[i - n_avg:i]) / n_avg
    share = abs(body) / rng
    if avg <= 0 or abs(body) <= big_x * avg or share < body_share:
        return None
    return {"side": "long" if body > 0 else "short", "candle": c["time"], "open": c["open"], "high": c["high"],
            "low": c["low"], "close": c["close"], "body": abs(body), "avg_body": avg, "body_x": abs(body) / avg,
            "body_share": share, "mid": (c["high"] + c["low"]) / 2}


def touched(side, mid, low, high):
    """Did a price range [low, high] reach the mid (long: at/below it, short: at/above it)?"""
    return low <= mid if side == "long" else high >= mid


def ist(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%Y-%m-%d %H:%M")


def hm(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%d %b %H:%M")


class Retrace4h:
    def __init__(self, bot, cfg=None):
        self.b, self.c = bot, cfg or load_cfg()
        self.st = bot.state.setdefault("retrace4h", {})
        for k, v in (("armed", {}), ("last_bar", 0), ("used", {})):
            self.st.setdefault(k, v)
        self.own_prods, self.own_prods_ts = {}, 0.0
        self.pegged_src, self.pegged, self.clean, self.excluded_day = None, [], {}, None
        self.job = None
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="retrace4h")
        self.last_poll = 0.0
        self.ready = False              # no price watch until the first candle check after a start has run: armed
                                        # setups from state.json may have been traded / expired while the bot was off
        self.lock = threading.Lock()

    # ---- books ----
    def ensure_books(self):
        books, made = self.b.state["books"], []
        for name in BOOKS:
            if name not in books:
                bk = self.b.new_book(round(self.c["start_balance"], 4))
                bk["since"] = datetime.now(IST).isoformat(timespec="seconds")
                books[name] = bk
                made.append(name)
        if made:
            self.b.save_state()
        return made

    def startup_line(self):
        c = self.c
        return (f"\n4H RETRACE LONG / 4H RETRACE SHORT [PAPER]: ON, ${c['start_balance']:g} each, {c['leverage']:g}x, "
                f"up to {c['max_open']} trades per book (all free margin, 2nd / 3rd only from an impact-capped entry's leftover, "
                f">= {c['min_trade_margin'] * 100:g}% of the book), no stablecoins / pegged (avg 4h body >= "
                f"{c['min_avg_body_pct'] * 100:g}%) | 4h body > {c['big_x']:g}x the 24-candle average and >= "
                f"{c['body_share'] * 100:g}% of the range; entry back at its 50% within {c['window_h']:g}h (cap "
                f"{c['entry_cap_pct'] * 100:g}% past the mid) | stop {c['stop_pct'] * 100:g}%, 1R = {c['stop_pct'] * 100:g}%"
                + (" until the 15m entry candle closes, then 1 tick beyond it (max 2%)" if c["stop_15m"] else
                   " fixed for the whole trade") +
                f", BE {c['be_r']:g}R, trail from {c['trail_start_r']:g}R, no target")

    def prods(self):
        """The universe without stablecoins / pegged tokens (EXCLUDE_PEGGED, base starting / ending with USD)."""
        r1 = getattr(self.b, "rsi1h", None)
        if r1 is not None and r1.prods:
            src = r1.prods
        else:
            if not self.own_prods or time.time() - self.own_prods_ts > 3600:
                try:
                    self.own_prods = R.Rsi1h.universe(self)
                    self.own_prods_ts = time.time()
                except Exception:  # noqa: BLE001
                    log.exception("4H RETRACE universe load failed")
            src = self.own_prods
        if src is not self.pegged_src:
            names = self.c["exclude_pegged"]
            self.pegged_src = src
            self.pegged = sorted(s for s in src if is_pegged(s, names))
            out = set(self.pegged)
            self.clean = {s: p for s, p in src.items() if s not in out}
        self.log_excluded()
        return self.clean

    def log_excluded(self):
        """At startup and once per IST day: the symbols left out of the universe as stablecoins / pegged tokens."""
        day = datetime.now(IST).strftime("%Y-%m-%d")
        if not self.pegged_src or self.excluded_day == day:
            return
        self.excluded_day = day
        log.info("4H RETRACE excluded as stablecoin / pegged (%d): %s", len(self.pegged), ", ".join(self.pegged) or "none")
        self.b.event("4H_EXCLUDED", symbols=self.pegged, names=sorted(self.c["exclude_pegged"]),
                     rule="EXCLUDE_PEGGED or base asset starting / ending with USD")

    def full_reason(self, book):
        """(reason, short) when the book can take no new trade (3 open, or no leftover / too small), else None."""
        b, c = self.b, self.c
        n = len(b.book_trades(book))
        if n >= c["max_open"]:
            return f"{n} of {c['max_open']} trades open", "max open trades"
        return R.avail_margin(b, book, c["min_trade_margin"])[1]

    def has_room(self, side):
        return self.full_reason(book_of(side)) is None

    # ---- schedule ----
    def tick(self, now, defer=False):
        """defer=True: return the price-watch hits as (24h volume, run) for the bot to run together with the other
        strategy of the shared books, highest volume first (29 Nov 2026); else run them here."""
        bar = int(now) // P4H * P4H
        if bar != self.st["last_bar"] and now >= bar + self.c["check_delay"] and self.job is None:
            prods = self.prods()
            if prods:
                self.job = (bar, self.pool.submit(self.fetch_all, sorted(prods), bar))
        if self.job is not None and self.job[1].done():
            bar_j, fut = self.job
            self.job = None
            try:
                self.on_close(now, bar_j, fut.result())
            except Exception:  # noqa: BLE001
                log.exception("4H RETRACE scan failed")
        self.expire(now)
        # every armed setup is watched, also while its book is full or the bot is paused (28 Nov 2026): the mid
        # trading then cancels the setup (no late entry)
        if self.ready and self.st["armed"] and now - self.last_poll >= self.c["poll_sec"]:
            self.last_poll = now
            try:
                return self.poll(now, defer)
            except Exception:  # noqa: BLE001
                log.exception("4H RETRACE price poll failed")
        return []

    def fetch_all(self, syms, bar):
        """Worker thread: per symbol, the setups among the closed 4h candles whose 24 h window is still open, each
        with whether its mid already traded since (later closed candles, and the forming one for older setups)."""
        c = self.c
        win = c["window_h"] * 3600

        def one(sym):
            for _ in range(2):
                try:
                    cand = self.b.data.candles(sym, "4h", N_CANDLES, bar + 1)
                except Exception as ex:  # noqa: BLE001
                    err = str(ex)[:80]
                    time.sleep(1)
                    continue
                closed = [x for x in cand if x["time"] + P4H <= bar]
                forming = [x for x in cand if x["time"] == bar]
                if not closed or closed[-1]["time"] != bar - P4H:
                    err = "last 4h candle not in yet"
                    time.sleep(2)
                    continue
                out = []
                for i in range(max(N_AVG, len(closed) - 7), len(closed)):
                    s = setup_at(closed, i, c["big_x"], c["body_share"])
                    if not s or s["candle"] + P4H + win <= bar:
                        continue
                    later = closed[i + 1:] + (forming if i < len(closed) - 1 else [])
                    hit = next((x for x in later if touched(s["side"], s["mid"], x["low"], x["high"])), None)
                    s["new"] = i == len(closed) - 1
                    s["touched_at"] = hit["time"] if hit else None
                    out.append(s)
                return sym, out, None
            return sym, None, err

        res, errors = {}, 0
        with ThreadPoolExecutor(max_workers=max(1, c["fetch_workers"])) as ex:
            for sym, out, err in ex.map(one, syms):
                if out is None:
                    errors += 1
                elif out:
                    res[sym] = out
        return {"res": res, "errors": errors, "n": len(syms)}

    def on_close(self, now, bar, job):
        armed, used = self.st["armed"], self.st["used"]
        n_setup = n_armed = n_cancel = n_quiet = 0
        win = self.c["window_h"] * 3600
        for sym, sets in job["res"].items():
            for s in sets:
                key = f"{sym}|{s['side']}|{s['candle']}"
                if s["new"]:
                    n_setup += 1
                    self.b.event("4H_SETUP", book=book_of(s["side"]), strategy=strat_of(s["side"]), side=s["side"], symbol=sym,
                                 candle=ist(s["candle"]), open=s["open"], high=s["high"], low=s["low"],
                                 close=s["close"], body_share=round(s["body_share"], 3),
                                 avg_body=round(s["avg_body"], 10), body_x=round(s["body_x"], 2), mid=s["mid"])
                if key in armed or key in used or not s["new"]:
                    continue                    # only the 4h candle that just closed arms (no late pick-up after a restart)
                if too_quiet(s["avg_body"], s["close"], self.c["min_avg_body_pct"]):
                    used[key] = s["candle"]
                    why = (f"pegged / too quiet: average 4h body {s['avg_body'] / s['close'] * 100:.3f}% of the price < "
                           f"{self.c['min_avg_body_pct'] * 100:g}%")
                    self.b.event("4H_SKIP", book=book_of(s["side"]), strategy=strat_of(s["side"]), side=s["side"],
                                 symbol=sym, candle=ist(s["candle"]), mid=s["mid"], reason=why)
                    self.candidate({"side": s["side"], "symbol": sym, "cand": {}, "skip_reason": "pegged / too quiet",
                                    "setup": dict(s, vol24h=None)}, "", now, check="skip")
                    n_quiet += 1
                    continue
                if s["touched_at"] is not None:
                    used[key] = s["candle"]
                    why = f"mid traded at {ist(s['touched_at'])} before it was watched: no late entry"
                    self.b.event("4H_CANCEL", book=book_of(s["side"]), strategy=strat_of(s["side"]), side=s["side"], symbol=sym,
                                 candle=ist(s["candle"]), mid=s["mid"], reason=why)
                    self.candidate({"side": s["side"], "symbol": sym, "cand": {}, "skip_reason": why,
                                    "setup": dict(s, vol24h=None)}, "", now, check="cancel")
                    n_cancel += 1
                    continue
                a = {"symbol": sym, "side": s["side"], "candle": s["candle"], "mid": s["mid"], "open": s["open"],
                     "high": s["high"], "low": s["low"], "close": s["close"], "body_x": round(s["body_x"], 2),
                     "body_share": round(s["body_share"], 3), "expires": s["candle"] + P4H + int(win),
                     "vol24h": (self.prods().get(sym) or {}).get("vol24h"), "next_try": 0}
                armed[key] = a
                n_armed += 1
                self.b.event("4H_ARMED", book=book_of(s["side"]), strategy=strat_of(s["side"]), side=s["side"], symbol=sym, candle=ist(s["candle"]),
                             mid=s["mid"], expires=ist(a["expires"]))
        self.st["universe"] = job["n"]                                  # coins scanned (mintoro-api)
        cut = now - 3 * 86400
        self.st["used"] = {k: v for k, v in used.items() if v >= cut}
        self.st["last_bar"] = bar
        self.ready = True
        self.b.save_state()
        log.info("4H RETRACE %s close: %d symbols (%d errors) | setups %d, armed %d new / %d now, cancelled %d, "
                 "too quiet %d", hm(bar - P4H), job["n"], job["errors"], n_setup, n_armed, len(armed), n_cancel, n_quiet)

    def cancel(self, key, why, ltp=None, now=None, sig=None):
        """Drop an armed setup: 4H_CANCEL event and a candidates.csv row (taken=no, level, LTP, distance)."""
        a = self.st["armed"].pop(key, None)
        if a:
            self.st["used"][key] = a["candle"]
            self.b.event("4H_CANCEL", book=book_of(a["side"]), strategy=strat_of(a["side"]), side=a["side"], symbol=a["symbol"],
                         candle=ist(a["candle"]), mid=a["mid"], reason=why,
                         **({"price": ltp, "distance_pct": round(R.dist_pct(ltp, a["mid"]), 4)} if ltp else {}))
            if sig is None:
                sig = {"side": a["side"], "symbol": a["symbol"], "setup": a, "cand": {"ltp": ltp}}
            sig["skip_reason"] = why
            self.candidate(sig, "", now or time.time(), check="cancel")

    def expire(self, now):
        gone = [k for k, a in self.st["armed"].items() if now >= a["expires"]]
        for k in gone:
            self.cancel(k, f"expired: {self.c['window_h']:g}h after the setup candle closed without an entry")
        if gone:
            self.b.save_state()

    # ---- live price watch ----
    def poll(self, now, defer=False):
        px = self.b.all_prices()
        hits = []
        for key, a in self.st["armed"].items():
            p = px.get(a["symbol"]) or 0
            if p > 0 and now >= a.get("next_try", 0) and ((p <= a["mid"]) if a["side"] == "long" else (p >= a["mid"])):
                hits.append((key, a, p))
        hits.sort(key=lambda h: -(h[1].get("vol24h") or 0))          # highest 24h volume first
        sigs = [(a.get("vol24h") or 0, (lambda key=key, a=a, p=p, rank=rank: self.hit(key, a, p, rank, now)))
                for rank, (key, a, p) in enumerate(hits, 1)]
        if defer:
            return sigs
        for _, run in sigs:
            run()
        if sigs:
            self.b.save_state()
        return []

    def hit(self, key, a, p, rank, now):
        """The mid traded (last price p): enter inside the band, or cancel (no late entry)."""
        if key not in self.st["armed"]:
            return
        band = R.entry_band(a["side"], a["mid"], self.c["entry_cap_pct"], both=True)
        if self.b.state.get("paused"):
            return self.cancel(key, R.LATE_PAUSED.replace("level", "mid"), p, now)
        if not self.has_room(a["side"]):
            return self.cancel(key, FULL, p, now)            # the book is full: never entered later
        if not R.in_band(p, band):
            return self.cancel(key, R.late_cap(p, a["mid"], band), p, now)
        sig = {"side": a["side"], "symbol": a["symbol"], "setup": a, "ltp": p, "cand": {"ltp": p}}
        try:
            self.enter(sig, now)
        except Exception:  # noqa: BLE001
            log.exception("4H RETRACE entry failed")
            sig["skip_reason"] = "error"
        if sig.get("late"):
            return self.cancel(key, sig["late"], p, now, sig=sig)
        if sig.get("taken"):
            self.st["armed"].pop(key, None)
            self.st["used"][key] = a["candle"]                       # one entry per setup candle
        else:
            a["next_try"] = now + self.c["retry_sec"]
        self.candidate(sig, rank, now)

    def skip(self, sig, reason, short=None):
        sig["skip_reason"] = short or reason
        self.b.event("4H_SKIP", book=book_of(sig["side"]), strategy=strat_of(sig["side"]), side=sig["side"], symbol=sig["symbol"], reason=reason,
                     mid=sig["setup"]["mid"])

    def enter(self, sig, now):
        c, b = self.c, self.b
        side, sym, a = sig["side"], sig["symbol"], sig["setup"]
        BOOK = book_of(side)
        p = self.prods().get(sym)
        cand = sig["cand"]
        if len(b.book_trades(BOOK)) >= c["max_open"]:
            return self.skip(sig, f"{BOOK} already has {len(b.book_trades(BOOK))} trades open", "max open trades")
        avail, why = R.avail_margin(b, BOOK, c["min_trade_margin"])      # all free margin, or the leftover
        if why:
            return self.skip(sig, why[0], why[1])
        if p is None:
            return self.skip(sig, "not in the universe any more", "not in universe")
        if any(t["product_id"] == p["id"] for t in b.book_trades(BOOK)):     # never twice in the same book
            return self.skip(sig, f"this coin is already held by {BOOK}", "already held")
        try:
            ob = b.data.orderbook(sym, c["book_depth"])
        except Exception as ex:  # noqa: BLE001
            return self.skip(sig, f"order book lookup failed: {str(ex)[:120]}", "no order book")
        lv = ob[1] if side == "long" else ob[0]
        if not lv:
            return self.skip(sig, "empty order book", "no order book")
        tick, lev = p["tick"], c["leverage"]
        band = R.entry_band(side, a["mid"], c["entry_cap_pct"], both=True)    # mid x (1 -/+ 0.1%)
        cap = R.band_cap(side, band, tick)
        entry = lv[0][0]
        cand.update(level=a["mid"], entry_cap=cap)
        if (side == "long" and entry < band[0]) or (side == "short" and entry > band[1]):
            sig["late"] = R.late_cap(entry, a["mid"], band) + " [order book]"   # beyond the mid: cancelled
            return self.skip(sig, sig["late"], "past the cap")
        if (side == "long" and entry > cap) or (side == "short" and entry < cap):
            return self.skip(sig, f"best {'ask' if side == 'long' else 'bid'} {entry:g} is beyond the cap {cap:g} "
                                  f"({c['entry_cap_pct'] * 100:g}% past the mid {a['mid']:g})", "beyond cap")
        stop = R.hard_stop_for(side, entry, tick, c["stop_pct"])
        liq = R.liq_price(side, entry, lev, c["mmr"])
        liq_pct = abs(liq - entry) / entry
        cand.update(liq_price=R.round_tick(liq, tick, "nearest"), stop_used=stop, hard_stop=stop,
                    stop_pct=abs(entry - stop) / entry * 100)
        if liq_pct <= c["stop_pct"] + b.cfg.get("entry_slip_cap_pct", 0.001):
            return self.skip(sig, f"liquidation {liq:g} ({liq_pct * 100:.2f}%) is not beyond the stop {stop:g}",
                             "liquidation before stop")
        equity = b.book(BOOK)["balance"]                                # cash + margin in open trades
        free = avail                                                    # all free margin (or the leftover)
        impact = R.impact_limit(lv, p["cv"], c["max_impact"])           # order book: average fill within 0.05%
        n, info = R.size_for(free, lev, entry, p["cv"], p["min_notional"], impact)
        cand.update(free_margin=round(free, 4), target_qty=info.get("target_qty"), impact_qty=info.get("impact_qty"))
        if n < 1:
            return self.skip(sig, f"size: {info.get('skip')}", info.get("short", "size (min notional)"))
        need = c["min_trade_margin"] * equity
        if info["margin"] < need:
            return self.skip(sig, f"too small: margin ${info['margin']:.2f} ({info['binding']} binds) < "
                                  f"{c['min_trade_margin'] * 100:g}% of the book's balance ${equity:.2f} (${need:.2f})",
                             "too small")
        cand["size"] = n * p["cv"]
        tx = {"side": side, "symbol": sym, "product_id": p["id"], "contracts": n, "cv": p["cv"], "tick": tick}
        why = b.capped_entry(tx, p["min_notional"], ob, impact_qty=impact,
                             impact_capped=info["binding"] == "price impact", sweep=R.walk_price(lv, n * p["cv"]),
                             cap=cap)
        cand["exec"] = tx.get("exec")
        if why:
            return self.skip(sig, f"{why} (capped IOC entry, cap {cap:g})", why)
        n, entry = tx["contracts"], tx["entry"]
        qty = n * p["cv"]
        cand["size"] = qty
        stop = R.hard_stop_for(side, entry, tick, c["stop_pct"])
        r = entry * c["stop_pct"]
        liq = R.round_tick(R.liq_price(side, entry, lev, c["mmr"]), tick, "nearest")
        loss_usd, loss_pct = R.loss_if_stopped(side, qty, entry, stop, b.cfg["fee_pct_per_side"], equity)
        cand.update(stop_used=stop, stop_pct=abs(entry - stop) / entry * 100, hard_stop=stop, liq_price=liq,
                    loss_pct_if_stopped=round(loss_pct, 2), r_pct=round(c["stop_pct"] * 100, 3))
        info.update(notional=qty * entry, risk_usd=qty * abs(entry - stop), margin=qty * entry / lev)
        x = tx["exec"]
        detail = (f"{'green' if side == 'long' else 'red'} 4h candle {hm(a['candle'])} IST (O {a['open']:g} H "
                  f"{a['high']:g} L {a['low']:g} C {a['close']:g}): body {a['body_x']:.2f}x the 24-candle average, "
                  f"{a['body_share'] * 100:.0f}% of its range | entry back at its 50% {a['mid']:g} (cap {cap:g}, "
                  f"window until {hm(a['expires'])} IST) | stop {stop:g} ({c['stop_pct'] * 100:g}%), 1R "
                  f"{c['stop_pct'] * 100:g}%, BE {c['be_r']:g}R, trail from {c['trail_start_r']:g}R, no target"
                  f" | fill {qty:g}/{x['qty_intended']:g} @ {entry:g} (ref {x['entry_ref']:g}, cap {x['entry_cap']:g}, "
                  f"{x['entry_children']} IOC, slippage {x['entry_slip_pct']:+.3f}% = ${x['entry_slip_usd']:.4f}"
                  + (", price-impact limit" if x["liq_capped"] == "yes" else "") + ")"
                  f" | size: target {info['target_qty']:g} (free ${free:.2f} x {lev:g}), impact limit "
                  f"{info['impact_qty']:g} | liq {liq:g}, loss if stopped ${loss_usd:.2f} = {loss_pct:.1f}% of the book")
        t = {"mode": b.cfg["mode"], "book": BOOK, "side": side, "symbol": sym, "product_id": p["id"],
             "contracts": n, "cv": p["cv"], "tick": tick, "entry": entry, "stop": stop, "tp": None,
             "signal_close": sig["ltp"], "rsi": None, "strategy": "retrace4h", "strategy_name": strat_of(side),
             "extra": {"detail": detail, "mid": a["mid"], "candle": a["candle"], "cap": cap, "r": r,
                       "last_price": sig["ltp"], "target_qty": info["target_qty"], "impact_qty": info["impact_qty"],
                       "size_binding": info["binding"], "free_margin": round(free, 4), "equity": round(equity, 4)},
             "ob": None, "setup_time": a["candle"], "opened_ts": int(now), "last_checked": int(now),
             "equity": equity, "protected": None, "stop_source": "hard", "exec": tx["exec"],   # 2% until the 15m stop
             "leverage": lev, "margin": info["margin"], "hard_stop": stop, "liq_price": liq,
             "loss_if_stopped_usd": round(loss_usd, 4), "loss_if_stopped_pct": round(loss_pct, 2),
             # 30 Nov 2026: 2% hard stop until the 15m candle (UTC quarter-hour) holding the entry closes, then 1 tick
             # beyond that candle's low / high, never further than 2% (stop_15m below); no BE / trail before that
             "trail": not c["stop_15m"], "trail_r": 0, "stop_set": True, "touch_close": 0, "tc_low": entry,
             "tc_high": entry, "be_r": c["be_r"], "trail_start_r": c["trail_start_r"]}
        if c["stop_15m"]:                  # 30 Nov - 4 Dec 2026 only (RETRACE_15M_STOP=1)
            t["stop15"] = {"close": (int(now) // P15M + 1) * P15M, "done": False}
        sig["taken"] = True
        R.record_leftover(b.book(BOOK), x["liq_capped"], free, info["margin"], sym, now)
        b.finish_entry(t, info, now)
        t["risk0"] = t["r_entry"] = r      # 1R = 2% of the entry (the stop rounds to the tick), fixed at entry
        b.save_state()

    # ---- the 15m entry-candle stop (30 Nov 2026) ----
    @staticmethod
    def stop_from_15m(side, entry, candle, tick, cap_pct):
        """(stop, why): 1 tick below the 15m candle's low (long) / above its high (short), or the cap_pct (2%) stop
        when that is further from the entry."""
        if side == "long":
            s = R.round_tick(candle["low"] - tick, tick, "down")
            cap = R.round_tick(entry * (1 - cap_pct), tick, "up")
            return (s, "15m low") if s >= cap and s < entry else (cap, "2% cap")
        s = R.round_tick(candle["high"] + tick, tick, "up")
        cap = R.round_tick(entry * (1 + cap_pct), tick, "down")
        return (s, "15m high") if s <= cap and s > entry else (cap, "2% cap")

    def manage(self, t, now):
        """Paper exits of a 4H RETRACE trade (bot.manage_ema20_paper): until the entry's 15m candle closes, the 2% hard
        stop on 1-minute candles (no BE / trail); then the 15m stop, 1R = entry -> that stop, BE 2R, trail from 3R.
        Returns the exit (dict) or None. Trades opened before 30 Nov 2026 have no stop15 and keep the fixed 2% stop."""
        b, st = self.b, t.get("stop15")
        if not st or st.get("done"):
            return b.check_exit_by_candles(t, now)
        if now < st["close"] + STOP_DELAY:
            return b.check_exit_by_candles(t, now, allow_be=False)
        res = b.check_exit_by_candles(t, st["close"], allow_be=False)      # the 1-minute candles up to the 15m close
        if res:
            return res
        try:
            cand = b.data.candles(t["symbol"], "15m", 3, st["close"] + 1)
        except Exception as ex:  # noqa: BLE001
            log.warning("4H RETRACE 15m stop %s: %s", t["symbol"], ex)
            return None
        c = next((x for x in cand if x["time"] == st["close"] - P15M), None)
        if c is None:
            return None                                                   # candle not in yet: next check
        old = t["stop"]
        stop, why = self.stop_from_15m(t["side"], t["entry"], c, t["tick"], self.c["stop_pct"])
        t["stop"] = t["orig_stop"] = stop
        t["risk0"] = abs(t["entry"] - stop)
        t["stop_source"] = "15m" if why.startswith("15m") else "hard"
        t["trail"] = True
        st.update(done=True, candle=c["time"], high=c["high"], low=c["low"], stop=stop, why=why)
        if t.get("contracts") and t.get("cv"):
            t["loss_if_stopped_usd"], t["loss_if_stopped_pct"] = (round(x, 4) for x in R.loss_if_stopped(
                t["side"], t["contracts"] * t["cv"], t["entry"], stop, b.cfg["fee_pct_per_side"], t.get("equity") or 0))
        b.save_state()
        r_pct = t["risk0"] / t["entry"] * 100
        hm15 = lambda ts: datetime.fromtimestamp(ts, IST).strftime("%H:%M")  # noqa: E731
        b.event("STOP_SET", book=t["book"], strategy=t.get("strategy_name"), side=t["side"], symbol=t["symbol"],
                candle=ist(c["time"]), candle_high=c["high"], candle_low=c["low"], old_stop=old, stop=stop, why=why,
                r_pct=round(r_pct, 3))
        lvl = f"low {c['low']:g}" if t["side"] == "long" else f"high {c['high']:g}"
        name = t.get("strategy_name")
        tg = f"{t['book']} · {name}" if name and name != t["book"] else t["book"]
        b.tg.send(f"STOP SET [{tg}] {t['symbol']} {t['side'].upper()} [{t['mode']}]\n"
                  f"15m entry candle {hm15(c['time'])}-{hm15(c['time'] + P15M)} IST closed, {lvl}: stop {old:g} -> {stop:g} "
                  f"({r_pct:.2f}% from entry {t['entry']:g}, {why}).\n1R = {t['risk0']:.6g}; stop to entry at "
                  f"{t.get('be_r', 2):g}R, trailing in whole R from {t.get('trail_start_r', 3):g}R. Loss if stopped "
                  f"{t.get('loss_if_stopped_pct', 0):.1f}% of {t['book']}.")
        return b.check_exit_by_candles(t, now)                             # the rest, with the new stop / BE / trail

    def candidate(self, sig, rank, now, check="price back at the 4h mid"):
        try:
            a, c = sig["setup"], sig.get("cand") or {}
            row = {"time": datetime.fromtimestamp(now, IST).strftime("%Y-%m-%d %H:%M:%S"), "bot": "binance-bot",
                   "book": book_of(sig["side"]), "strategy": strat_of(sig["side"]), "symbol": sig["symbol"],
                   "side": sig["side"].upper(), "check": check, "taken": "yes" if sig.get("taken") else "no",
                   "reason": "" if sig.get("taken") else sig.get("skip_reason", ""), "rank": rank,
                   "ltp": c.get("ltp"), "level": a["mid"], "range_low": a["low"], "range_high": a["high"],
                   "candle_open": a["open"], "candle_colour": "green" if a["side"] == "long" else "red",
                   "distance_pct": round((c["ltp"] / a["mid"] - 1) * 100, 4) if c.get("ltp") else None,
                   "ref_time": ist(a["candle"]), "stop_used": c.get("stop_used"),
                   "stop_pct": round(c["stop_pct"], 3) if c.get("stop_pct") is not None else None,
                   "size": c.get("size"), "vol24h_usdt": round(a["vol24h"]) if a.get("vol24h") else None,
                   "rank_by": "volume" if rank != "" else "", "r_pct": c.get("r_pct")}
            x = c.get("exec") or {}
            row.update({k: x.get(k) for k in ("depth5_qty", "liq_cap_qty", "liq_capped", "entry_ref", "entry_cap",
                                              "entry_avg", "entry_slip_pct", "entry_children", "qty_intended",
                                              "qty_filled")})
            if not x.get("entry_cap") and c.get("entry_cap"):
                row["entry_cap"] = c["entry_cap"]
            row["entry_slip_money"] = x.get("entry_slip_usd")
            row.update({k: c.get(k) for k in ("free_margin", "target_qty", "impact_qty", "hard_stop", "liq_price",
                                              "loss_pct_if_stopped")})
            path = os.path.join(self.b.cfg["data_dir"], "candidates.csv")
            new = not os.path.exists(path)
            with open(path, "a", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=R.CAND_COLS, extrasaction="ignore")
                if new:
                    w.writeheader()
                w.writerow({k: ("" if v is None else v) for k, v in row.items()})
        except Exception as ex:  # noqa: BLE001
            log.warning("candidates.csv (4H RETRACE): %s", ex)

    def status_lines(self):
        armed = sorted(self.st["armed"].values(), key=lambda a: -(a.get("vol24h") or 0))
        n = {sd: sum(1 for a in armed if a["side"] == sd) for sd in ("long", "short")}
        return ([f"4H RETRACE LONG / SHORT: armed {n['long']} / {n['short']}"
                 + (f" | last 4h check {hm(self.st['last_bar'] - P4H)}" if self.st["last_bar"] else "")]
                + [f"  {a['side'].upper()} {a['symbol']} mid {a['mid']:g} (4h {hm(a['candle'])}), until "
                   f"{hm(a['expires'])}" for a in armed[:6]])

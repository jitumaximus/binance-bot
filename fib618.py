"""
FIB 61.8 LONG / FIB 61.8 SHORT on Binance USDT-M perpetuals (4 Dec 2026). PAPER ONLY (refuses live, like rsi1h.py).
Started by bot.py when FIB_ENABLED=1 (default) in paper mode on EXCHANGE=binance. Two own $100 books.

UNIVERSE  TRADING USDT perpetuals with 24h quote volume >= $500k; stablecoins / pegged tokens excluded: by name
          (retrace4h EXCLUDE_PEGGED, base asset starting / ending with USD; listed at startup and once a day,
          FIB_EXCLUDED) and by behaviour: a break whose previous 24 4h candles (built from the 1h candles, UTC 4h)
          average a body below MIN_AVG_BODY_PCT (0.3%) of the price is skipped (FIB_SKIP "pegged / too quiet").
STRUCTURE 1h candles (UTC hours), checked FIB_CHECK_DELAY_SEC (8 s) after every 1h close on the candle that just closed
          (no late pick-up after a restart). Swing high = a 1h high above the highs of the 3 candles on each side
          (swing low: the mirror); a swing is known once the 3rd candle after it has closed (only confirmed swings).
          PUMP (long): the 1h candle CLOSES above the last confirmed swing high (first close above it). Leg low = the
          lowest low from that swing high to the break; leg high = the highest high since the leg low, extended later
          while price makes new highs (5m highs). CRASH (short): the mirror. Trend filter: leg >= FIB_MIN_LEG_ATR (5)
          x ATR(14, 1h, Wilder) at the break. Levels from the extreme: long 61.8% = high - 0.618 x leg, 78.6% = high -
          0.786 x leg (short: low + ...). One setup per coin and side; a newer break replaces a waiting setup.
ENTRY     after every 5m close (+8 s): long = the first 5m candle with low <= the 61.8% level that CLOSES >= it and does
          not make a new leg high (short: high >= 61.8%, close <= it, no new leg low). Level = that 5m close; entry
          only within ENTRY_LEVEL_CAP_PCT (0.1%) of it through the executor (capped IOC children, one retry), else
          FIB_SKIP (no late entry; the setup ends either way). Cancelled (FIB_CANCEL) on a 5m close beyond the 100%
          level (long: below the leg low), FIB_EXPIRE_H (48 h) after the break, or when replaced.
STOP      0.1% beyond the 78.6% level (long: 78.6% x 0.999), never more than FIB_MAX_STOP_PCT (2%) from the entry;
          liquidation must be beyond the stop. 1R = entry -> stop at entry (r_entry, never changed).
TARGET    (6 Dec 2026) the leg's extreme at entry (long: the leg high) or FIB_TARGET_MAX_R (5) R from the entry, whichever
          is closer; exit at market when touched (TARGET).
TRAIL     (6 Dec 2026) no breakeven. Once the best move reaches FIB_TRAIL_START_R (3) R the stop goes to entry +/- 2R, then
          stays (floor(best R) - 1) R from the entry as the best move grows (4R -> 3R, 5R -> 4R ...); exit TRAIL_STOP.
          Every move logs a TRAIL event (best R, new stop). Stops, trail and target on 1-minute candles. Trades opened
          before 6 Dec get the same rules at startup (upgrade_open), from their best R since entry; one already past its
          new stop (or target) exits at market.
SIZE      FIB_SIZING=full (default): as the 4H RETRACE books (all free margin x 15 within the 0.05% impact limit, a 2nd /
          3rd trade only from an impact-capped entry's leftover, >= MIN_TRADE_MARGIN_PCT of the book, max 3, a coin
          never twice in the same book). FIB_SIZING=risk: margin x 15 sized so the stop loses FIB_RISK_PCT (3%) of the
          book, never above full size; the unused margin stays tradable for a 2nd / 3rd trade (no 25% minimum).
LOG       events FIB_BREAK, FIB_ARMED, FIB_ENTRY (with the bot's ENTRY), FIB_CANCEL, FIB_SKIP; candidates.csv rows;
          trades carry leg_atr and us_hours (09:30-16:00 New York, weekdays).
"""
import csv
import math
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from zoneinfo import ZoneInfo

import retrace4h as X
import rsi1h as R

log = logging.getLogger("bot")
IST = ZoneInfo("Asia/Kolkata")
NY = ZoneInfo("America/New_York")
P1H, P5M = 3600, 300
LONG_BOOK, SHORT_BOOK = "FIB 61.8 LONG", "FIB 61.8 SHORT"
BOOKS = (LONG_BOOK, SHORT_BOOK)
N_1H = 110                 # 1h candles per symbol and hour: swings, ATR(14) warm-up, 24 complete 4h candles
N_5M = 98                  # 5m candles per armed symbol: covers 8 h of missed checks
SWING_N = 3
ATR_N = 14


def book_of(side):
    return LONG_BOOK if side == "long" else SHORT_BOOK


def strat_of(side):
    return book_of(side)


def load_cfg(env=None):
    e = os.environ if env is None else env
    c = R.load_cfg(env)

    def f(k, d):
        try:
            return float(e.get(k, d))
        except (TypeError, ValueError):
            return float(d)
    sizing = str(e.get("FIB_SIZING", "full")).strip().lower()
    xc = X.load_cfg(env)                       # the 4H RETRACE stablecoin / pegged settings (EXCLUDE_PEGGED, MIN_AVG_BODY_PCT)
    c.update(exclude_pegged=xc["exclude_pegged"], min_avg_body_pct=xc["min_avg_body_pct"])
    c.update(enabled=str(e.get("FIB_ENABLED", "1")).strip().lower() in ("1", "true", "yes", "on"),
             min_leg_atr=f("FIB_MIN_LEG_ATR", 5), expire_h=f("FIB_EXPIRE_H", 48),
             max_stop_pct=f("FIB_MAX_STOP_PCT", 0.02), stop_buffer=f("FIB_STOP_BUFFER_PCT", 0.001),
             sizing=sizing if sizing in ("full", "risk") else "full", risk_pct=f("FIB_RISK_PCT", 3) / 100,
             check_delay=f("FIB_CHECK_DELAY_SEC", 8), fetch_workers=int(f("FIB_FETCH_WORKERS", 4)),
             start_balance=f("FIB_START_BALANCE", 100), leverage=f("FIB_LEVERAGE", 15),
             max_open=int(f("FIB_MAX_OPEN", 3)), target_max_r=f("FIB_TARGET_MAX_R", 5),
             trail_start_r=f("FIB_TRAIL_START_R", 3))
    return c


# ---------------- pure rules (unit-tested) ----------------
def atr(c, n=ATR_N):
    """Wilder ATR(n) at the last candle of c (needs n + 1 candles), else None."""
    if len(c) < n + 1:
        return None
    tr = [max(x["high"] - x["low"], abs(x["high"] - p["close"]), abs(x["low"] - p["close"])) for p, x in zip(c, c[1:])]
    a = sum(tr[:n]) / n
    for v in tr[n:]:
        a = (a * (n - 1) + v) / n
    return a


def swing(c, i, side, n=SWING_N):
    """Is c[i] a swing high (side 'long': its high above the n highs on each side) / swing low ('short')?"""
    if i < n or i + n >= len(c):
        return False
    nb = c[i - n:i] + c[i + 1:i + n + 1]
    return all(c[i]["high"] > x["high"] for x in nb) if side == "long" else all(c[i]["low"] < x["low"] for x in nb)


def levels(side, origin, extreme):
    """(61.8%, 78.6%) retracement levels of the leg origin -> extreme, measured from the extreme."""
    leg = abs(extreme - origin)
    if side == "long":
        return extreme - 0.618 * leg, extreme - 0.786 * leg
    return extreme + 0.618 * leg, extreme + 0.786 * leg


def find_break(c, side, min_leg_atr=5.0, n=SWING_N):
    """Closed 1h candles c (oldest first); the last one is the candle that just closed. The break of structure on it
    (long: first close above the last confirmed swing high; short: first close below the last confirmed swing low),
    as a dict with the leg and ATR, else None. d["ok"] = leg >= min_leg_atr x ATR(14)."""
    k = len(c) - 1
    if k < n + 1:
        return None
    sw = next((i for i in range(k - n, n - 1, -1) if swing(c[:k + 1], i, side, n)), None)
    if sw is None:
        return None
    lvl = c[sw]["high"] if side == "long" else c[sw]["low"]
    beyond = (lambda x: x["close"] > lvl) if side == "long" else (lambda x: x["close"] < lvl)
    if not beyond(c[k]) or any(beyond(x) for x in c[sw + 1:k]):
        return None                                   # no close beyond it, or the break came earlier
    seg = list(range(sw, k + 1))
    if side == "long":
        j = min(seg, key=lambda i: (c[i]["low"], -i))
        e = max(range(j, k + 1), key=lambda i: (c[i]["high"], i))
        origin, extreme = c[j]["low"], c[e]["high"]
    else:
        j = max(seg, key=lambda i: (c[i]["high"], i))
        e = min(range(j, k + 1), key=lambda i: (c[i]["low"], -i))
        origin, extreme = c[j]["high"], c[e]["low"]
    a = atr(c[:k + 1])
    leg = abs(extreme - origin)
    if not a or leg <= 0 or origin <= 0:
        return None
    return {"side": side, "swing_time": c[sw]["time"], "swing": lvl, "break_time": c[k]["time"] + P1H,
            "break_close": c[k]["close"], "origin": origin, "origin_time": c[j]["time"], "extreme": extreme,
            "extreme_time": c[e]["time"], "atr": a, "leg_atr": leg / a, "leg_pct": leg / origin * 100,
            "ok": leg >= min_leg_atr * a - 1e-12}


def avg_body_4h(c, n=24):
    """Average |close - open| / close of the last n complete UTC 4h candles built from the 1h candles c, or None."""
    groups = {}
    for x in c:
        groups.setdefault(x["time"] // 14400, []).append(x)
    full = [sorted(g, key=lambda x: x["time"]) for _, g in sorted(groups.items()) if len(g) == 4]
    if len(full) < n:
        return None
    bodies = [abs(g[-1]["close"] - g[0]["open"]) / g[-1]["close"] for g in full[-n:] if g[-1]["close"] > 0]
    return sum(bodies) / len(bodies) if bodies else None


def scan_one(c, min_leg_atr=5.0):
    """The hourly result for one symbol: its breaks on the last closed 1h candle, each with the 4h average body."""
    out = [d for d in (find_break(c, "long", min_leg_atr), find_break(c, "short", min_leg_atr)) if d]
    if out:
        ab = avg_body_4h(c)
        for d in out:
            d["avg_body_4h_pct"] = ab
    return out


def step_5m(s, x):
    """One closed 5m candle x against an armed setup s (updated in place: the leg extends). Returns 'cancel', 'entry'
    or None."""
    long = s["side"] == "long"
    if (x["close"] < s["origin"]) if long else (x["close"] > s["origin"]):
        return "cancel"
    if (x["high"] > s["extreme"]) if long else (x["low"] < s["extreme"]):
        s["extreme"] = x["high"] if long else x["low"]               # the leg extends: no entry on this candle
        s["extreme_time"] = x["time"]
        return None
    l618 = levels(s["side"], s["origin"], s["extreme"])[0]
    if long and x["low"] <= l618 and x["close"] >= l618:
        return "entry"
    if not long and x["high"] >= l618 and x["close"] <= l618:
        return "entry"
    return None


def stop_for(side, entry, l786, tick, buffer=0.001, max_pct=0.02):
    """(stop, basis): 0.1% beyond the 78.6% level, capped at max_pct from the entry."""
    if side == "long":
        s = R.round_tick(l786 * (1 - buffer), tick, "down")
        cap = R.round_tick(entry * (1 - max_pct), tick, "up")
        return (s, "78.6%") if s >= cap else (cap, "2% cap")
    s = R.round_tick(l786 * (1 + buffer), tick, "up")
    cap = R.round_tick(entry * (1 + max_pct), tick, "down")
    return (s, "78.6%") if s <= cap else (cap, "2% cap")


def target_for(side, entry, r, extreme, tick, max_r=5.0):
    """(target, basis): the leg's extreme, or max_r R from the entry when that is closer."""
    if side == "long":
        cap = entry + max_r * r
        return (R.round_tick(cap, tick, "down"), f"{max_r:g}R cap") if cap < extreme else (extreme, "leg extreme")
    cap = entry - max_r * r
    return (R.round_tick(cap, tick, "up"), f"{max_r:g}R cap") if cap > extreme else (extreme, "leg extreme")


def best_r(side, entry, r, candles):
    """The best favourable move since entry, in R, from candle highs (long) / lows (short)."""
    if not r or not candles:
        return 0.0
    if side == "long":
        return max(0.0, (max(c["high"] for c in candles) - entry) / r)
    return max(0.0, (entry - min(c["low"] for c in candles)) / r)


def trail_r(best, start_r=3.0):
    """The whole R reached once the trail is on (stop then at (that - 1) R), else 0."""
    k = int(math.floor(best + 1e-9))
    return k if k >= start_r else 0


def us_hours(ts):
    d = datetime.fromtimestamp(ts, NY)
    return d.weekday() < 5 and (9, 30) <= (d.hour, d.minute) < (16, 0)


def ist(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%Y-%m-%d %H:%M")


def hm(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%d %b %H:%M")


def leg_text(s):
    l618, l786 = levels(s["side"], s["origin"], s["extreme"])
    return (f"{'pump' if s['side'] == 'long' else 'crash'} {abs(s['extreme'] - s['origin']) / s['origin'] * 100:.1f}% "
            f"({s['leg_atr']:.1f}x ATR) {s['origin']:g} -> {s['extreme']:g}, 61.8% {l618:.6g}, 78.6% {l786:.6g}")


class Fib618:
    def __init__(self, bot, cfg=None):
        self.b, self.c = bot, cfg or load_cfg()
        self.st = bot.state.setdefault("fib618", {})
        for k, v in (("armed", {}), ("last_hour", 0), ("last_bar", 0), ("universe", 0)):
            self.st.setdefault(k, v)
        self.own_prods, self.own_prods_ts = {}, 0.0
        self.pegged, self.excluded_day = [], None
        self.hjob = self.mjob = None
        self.upgraded = False
        self.hpool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="fib-1h")
        self.mpool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="fib-5m")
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
        size = ("all free margin, 2nd / 3rd only from an impact-capped entry's leftover" if c["sizing"] == "full" else
                f"risk {c['risk_pct'] * 100:g}% of the book per stop, never above full size")
        return (f"\nFIB 61.8 LONG / FIB 61.8 SHORT [PAPER]: ON, ${c['start_balance']:g} each, {c['leverage']:g}x, up to "
                f"{c['max_open']} trades per book ({size}) | 1h break of a confirmed {SWING_N}-candle swing, leg >= "
                f"{c['min_leg_atr']:g}x ATR(14); entry on a 5m close back beyond 61.8% within {c['level_cap'] * 100:g}%"
                f" | stop {c['stop_buffer'] * 100:g}% beyond 78.6% (max {c['max_stop_pct'] * 100:g}%), target the leg's "
                f"extreme or {c['target_max_r']:g}R (closer), no BE, trail from {c['trail_start_r']:g}R (stop at "
                f"best R - 1) | setup ends on a 5m close beyond 100% or after {c['expire_h']:g}h")

    def prods(self):
        x = getattr(self.b, "retrace", None)
        if x is not None:
            p = x.prods()                                # already without stablecoins / pegged tokens
            if p:
                self.pegged = x.pegged
                return p
        if not self.own_prods or time.time() - self.own_prods_ts > 3600:
            try:
                names = self.c["exclude_pegged"]
                uni = R.Rsi1h.universe(self)
                self.pegged = sorted(s for s in uni if X.is_pegged(s, names))
                self.own_prods = {s: p for s, p in uni.items() if s not in set(self.pegged)}
                self.own_prods_ts = time.time()
            except Exception:  # noqa: BLE001
                log.exception("FIB 61.8 universe load failed")
        self.log_excluded()
        return self.own_prods

    def log_excluded(self):
        """At startup and once per IST day: the symbols left out as stablecoins / pegged tokens (by name)."""
        day = datetime.now(IST).strftime("%Y-%m-%d")
        if not self.own_prods or self.excluded_day == day:
            return
        self.excluded_day = day
        log.info("FIB 61.8 excluded as stablecoin / pegged (%d): %s", len(self.pegged), ", ".join(self.pegged) or "none")
        self.b.event("FIB_EXCLUDED", symbols=self.pegged, rule="EXCLUDE_PEGGED or base asset starting / ending with USD")

    def has_room(self, side):
        book = book_of(side)
        if len(self.b.book_trades(book)) >= self.c["max_open"]:
            return False
        return self.avail(book)[1] is None

    def avail(self, book):
        """(margin, None) or (0, (reason, short)): as rsi1h.avail_margin; risk sizing has no 25% minimum."""
        return R.avail_margin(self.b, book, self.c["min_trade_margin"] if self.c["sizing"] == "full" else 1e-9)

    def ev(self, kind, side, **kw):
        self.b.event(kind, book=book_of(side), strategy=strat_of(side), side=side, **kw)

    # ---- schedule ----
    def tick(self, now, defer=False):
        if not self.upgraded:
            self.upgraded = True
            self.upgrade_open(now)
        sigs = []
        hour = int(now) // P1H * P1H
        if hour != self.st["last_hour"] and now >= hour + self.c["check_delay"] and self.hjob is None:
            prods = self.prods()
            if prods:
                self.hjob = (hour, self.hpool.submit(self.scan_1h, sorted(prods), hour))
        if self.hjob is not None and self.hjob[1].done():
            h, fut = self.hjob
            self.hjob = None
            try:
                self.on_hour(now, h, fut.result())
            except Exception:  # noqa: BLE001
                log.exception("FIB 61.8 hourly scan failed")
        bar = int(now) // P5M * P5M
        if bar != self.st["last_bar"] and now >= bar + self.c["check_delay"] and self.mjob is None:
            syms = sorted({a["symbol"] for a in self.st["armed"].values()})
            self.mjob = (bar, self.mpool.submit(self.fetch_5m, syms, bar))
        if self.mjob is not None and self.mjob[1].done():
            bar_j, fut = self.mjob
            self.mjob = None
            try:
                sigs = self.on_5m(now, bar_j, fut.result())
            except Exception:  # noqa: BLE001
                log.exception("FIB 61.8 5m check failed")
        self.expire(now)
        if defer:
            return sigs
        for _, run in sorted(sigs, key=lambda s: -s[0]):
            run()
        if sigs:
            self.b.save_state()
        return []

    def fetch(self, syms, res, count, end, period, fn=None):
        """Worker thread: closed candles per symbol, only when the last one (ending at `end`) is in; fn reduces them
        (the hourly scan keeps only the breaks, not ~500 x 99 candles)."""
        def one(sym):
            err = ""
            for _ in range(2):
                try:
                    cand = self.b.data.candles(sym, res, count, end + 1)
                except Exception as ex:  # noqa: BLE001
                    err = str(ex)[:80]
                    time.sleep(1)
                    continue
                cand = [x for x in cand if x["time"] + period <= end]
                if not cand or cand[-1]["time"] != end - period:
                    err = "last candle not in yet"
                    time.sleep(2)
                    continue
                return sym, (fn(cand) if fn else cand), None
            return sym, None, err
        out, errors = {}, 0
        with ThreadPoolExecutor(max_workers=max(1, self.c["fetch_workers"])) as ex:
            for sym, val, err in ex.map(one, syms):
                if val is None:
                    errors += 1
                else:
                    out[sym] = val
        return {"res": out, "errors": errors, "n": len(syms)}

    def scan_1h(self, syms, hour):
        m = self.c["min_leg_atr"]
        return self.fetch(syms, "1h", N_1H, hour, P1H, lambda c: scan_one(c, m))

    def fetch_5m(self, syms, bar):
        return self.fetch(syms, "5m", N_5M, bar, P5M)

    # ---- hourly: breaks of structure ----
    def on_hour(self, now, hour, job):
        armed = self.st["armed"]
        n_brk = n_arm = n_small = n_quiet = 0
        vol = {s: (p or {}).get("vol24h") for s, p in (self.prods() or {}).items()}
        for sym, breaks in job["res"].items():
            for d in breaks:
                if d["break_time"] != hour:
                    continue
                n_brk += 1
                if not d["ok"]:
                    n_small += 1
                    continue
                side, key = d["side"], f"{sym}|{d['side']}"
                ab = d.get("avg_body_4h_pct")
                if ab is not None and ab < self.c["min_avg_body_pct"]:
                    n_quiet += 1                          # stablecoin / pegged by behaviour: never armed
                    self.ev("FIB_SKIP", side, symbol=sym, leg_origin=d["origin"], leg_extreme=d["extreme"],
                            reason=f"pegged / too quiet: average 4h body {ab * 100:.3f}% of the price < "
                                   f"{self.c['min_avg_body_pct'] * 100:g}%")
                    continue
                l618, l786 = levels(side, d["origin"], d["extreme"])
                self.ev("FIB_BREAK", side, symbol=sym, swing=d["swing"], swing_time=ist(d["swing_time"]),
                        break_time=ist(d["break_time"]), break_close=d["break_close"], leg_origin=d["origin"],
                        leg_extreme=d["extreme"], leg_pct=round(d["leg_pct"], 3), leg_atr=round(d["leg_atr"], 2),
                        atr=d["atr"])
                if key in armed:
                    self.cancel(key, "replaced by a newer break", now)
                a = dict(d, symbol=sym, expires=d["break_time"] + int(self.c["expire_h"] * 3600),
                         checked_to=d["break_time"], vol24h=vol.get(sym))
                a.pop("ok", None)
                armed[key] = a
                n_arm += 1
                self.ev("FIB_ARMED", side, symbol=sym, leg_origin=d["origin"], leg_extreme=d["extreme"],
                        level_618=l618, level_786=l786, expires=ist(a["expires"]))
        self.st.update(last_hour=hour, universe=job["n"])
        self.b.save_state()
        log.info("FIB 61.8 %s close: %d symbols (%d errors) | breaks %d (%d below %gx ATR, %d too quiet), armed %d new"
                 " / %d now", hm(hour), job["n"], job["errors"], n_brk, n_small, self.c["min_leg_atr"], n_quiet, n_arm,
                 len(armed))

    def cancel(self, key, why, now, x=None):
        a = self.st["armed"].pop(key, None)
        if a:
            self.ev("FIB_CANCEL", a["side"], symbol=a["symbol"], reason=why, leg_origin=a["origin"],
                    leg_extreme=a["extreme"], break_time=ist(a["break_time"]),
                    **({"candle": ist(x["time"] + P5M), "close": x["close"]} if x else {}))
            self.candidate(a, x, now, False, why.split(":")[0])

    def expire(self, now):
        gone = [k for k, a in self.st["armed"].items() if now >= a["expires"]]
        for k in gone:
            self.cancel(k, f"{self.c['expire_h']:g} h after the break", now)
        if gone:
            self.b.save_state()

    # ---- every 5m close: back at 61.8% ----
    def on_5m(self, now, bar, job):
        sigs, armed = [], self.st["armed"]
        for key, a in list(armed.items()):
            cand = job["res"].get(a["symbol"])
            if cand is None:
                continue
            for x in cand:
                if x["time"] < a["checked_to"]:
                    continue
                r = step_5m(a, x)
                a["checked_to"] = x["time"] + P5M
                if r == "cancel":
                    beyond = "below the leg low" if a["side"] == "long" else "above the leg high"
                    self.cancel(key, f"5m close beyond 100%: {x['close']:g} {beyond} {a['origin']:g}", now, x)
                    break
                if r == "entry":
                    armed.pop(key, None)
                    if x["time"] != bar - P5M:
                        self.skip(a, x, now, f"5m {hm(x['time'] + P5M)} closed back at 61.8% before it was watched: "
                                             f"no late entry", "not watched")
                    else:
                        sigs.append((a.get("vol24h") or 0, (lambda a=a, x=x: self.try_enter(a, x, now))))
                    break
        self.st["last_bar"] = bar
        self.b.save_state()
        return sigs

    def skip(self, a, x, now, reason, short, cand=None):
        self.ev("FIB_SKIP", a["side"], symbol=a["symbol"], reason=reason, level=x["close"] if x else None,
                leg_origin=a["origin"], leg_extreme=a["extreme"],
                **({"price": cand["ltp"], "distance_pct": round(R.dist_pct(cand["ltp"], x["close"]), 4)}
                   if cand and cand.get("ltp") and x else {}))
        self.candidate(a, x, now, False, short, cand)

    def try_enter(self, a, x, now):
        cand = {"ltp": None}
        why = self.enter(a, x, now, cand)
        if why:
            self.skip(a, x, now, why[0], why[1], cand)
        else:
            self.candidate(a, x, now, True, "", cand)

    def enter(self, a, x, now, cand):
        """Returns None when entered, else (reason, short reason)."""
        c, b = self.c, self.b
        side, sym, level = a["side"], a["symbol"], x["close"]
        BOOK = book_of(side)
        try:
            cand["ltp"] = b.all_prices().get(sym) or None
        except Exception:  # noqa: BLE001
            pass
        if b.state.get("paused"):
            return R.LATE_PAUSED, "paused"
        if len(b.book_trades(BOOK)) >= c["max_open"]:
            return f"{R.LATE_FULL} ({BOOK} already has {len(b.book_trades(BOOK))} trades open)", "book full"
        avail, why = self.avail(BOOK)
        if why:
            return f"{R.LATE_FULL} ({why[0]})", "book full"
        p = self.prods().get(sym)
        if p is None:
            return "not in the universe any more", "not in universe"
        if any(t["product_id"] == p["id"] for t in b.book_trades(BOOK)):      # never twice in the same book
            return f"this coin is already held by {BOOK}", "already held"
        band = R.entry_band(side, level, c["level_cap"], both=True)
        ltp = cand["ltp"]
        if ltp and not R.in_band(ltp, band):
            return R.late_cap(ltp, level, band), "past the cap"
        try:
            ob = b.data.orderbook(sym, c["book_depth"])
        except Exception as ex:  # noqa: BLE001
            return f"order book lookup failed: {str(ex)[:120]}", "no order book"
        lv = ob[1] if side == "long" else ob[0]
        if not lv:
            return "empty order book", "no order book"
        tick, lev, entry = p["tick"], c["leverage"], lv[0][0]
        if not R.in_band(entry, band):
            return R.late_cap(entry, level, band) + " [order book]", "past the cap"
        cap = R.band_cap(side, band, tick)
        l618, l786 = levels(side, a["origin"], a["extreme"])
        target = a["extreme"]
        stop, basis = stop_for(side, entry, l786, tick, c["stop_buffer"], c["max_stop_pct"])
        stop_frac = abs(entry - stop) / entry
        liq = R.liq_price(side, entry, lev, c["mmr"])
        liq_pct = abs(liq - entry) / entry
        cand.update(level=level, entry_cap=cap, stop_used=stop, hard_stop=stop, liq_price=R.round_tick(liq, tick, "nearest"),
                    stop_pct=stop_frac * 100)
        if (target <= entry) if side == "long" else (target >= entry):
            return f"target {target:g} is not beyond the entry {entry:g}", "no room to target"
        if stop_frac <= 0:
            return f"stop {stop:g} is not beyond the entry {entry:g}", "bad stop"
        if liq_pct <= stop_frac + b.cfg.get("entry_slip_cap_pct", 0.001):
            return f"liquidation {liq:g} ({liq_pct * 100:.2f}%) is not beyond the stop {stop:g}", "liquidation before stop"
        equity = b.book(BOOK)["balance"]
        free = avail
        budget = free if c["sizing"] == "full" else min(free, c["risk_pct"] * equity / stop_frac / lev)
        impact = R.impact_limit(lv, p["cv"], c["max_impact"])
        n, info = R.size_for(budget, lev, entry, p["cv"], p["min_notional"], impact)
        cand.update(free_margin=round(free, 4), target_qty=info.get("target_qty"), impact_qty=info.get("impact_qty"))
        if n < 1:
            return f"size: {info.get('skip')}", info.get("short", "size (min notional)")
        need = c["min_trade_margin"] * equity
        if c["sizing"] == "full" and info["margin"] < need:
            return (f"too small: margin ${info['margin']:.2f} ({info['binding']} binds) < {c['min_trade_margin'] * 100:g}% "
                    f"of the book's balance ${equity:.2f} (${need:.2f})", "too small")
        cand["size"] = n * p["cv"]
        tx = {"side": side, "symbol": sym, "product_id": p["id"], "contracts": n, "cv": p["cv"], "tick": tick}
        why = b.capped_entry(tx, p["min_notional"], ob, impact_qty=impact,
                             impact_capped=info["binding"] == "price impact", sweep=R.walk_price(lv, n * p["cv"]), cap=cap)
        cand["exec"] = tx.get("exec")
        if why:
            return f"{why} (capped IOC entry, cap {cap:g})", why
        n, entry = tx["contracts"], tx["entry"]
        qty = n * p["cv"]
        cand["size"] = qty
        stop, basis = stop_for(side, entry, l786, tick, c["stop_buffer"], c["max_stop_pct"])
        r = abs(entry - stop)
        target, target_basis = target_for(side, entry, r, a["extreme"], tick, c["target_max_r"])
        target_r = abs(target - entry) / r if r else 0.0
        liq = R.round_tick(R.liq_price(side, entry, lev, c["mmr"]), tick, "nearest")
        loss_usd, loss_pct = R.loss_if_stopped(side, qty, entry, stop, b.cfg["fee_pct_per_side"], equity)
        cand.update(stop_used=stop, hard_stop=stop, liq_price=liq, loss_pct_if_stopped=round(loss_pct, 2),
                    r_pct=round(r / entry * 100, 3), stop_pct=r / entry * 100)
        info.update(notional=qty * entry, risk_usd=qty * r, margin=qty * entry / lev)
        us = us_hours(now)
        xe = tx["exec"]
        where = "above" if side == "long" else "below"
        size_txt = (f"target {info['target_qty']:g} (free ${free:.2f} x {lev:g})" if c["sizing"] == "full" else
                    f"target {info['target_qty']:g} (risk {c['risk_pct'] * 100:g}%: margin ${budget:.2f} of free "
                    f"${free:.2f}, x {lev:g})")
        detail = (f"{leg_text(a)} | 5m close {level:g} back {where} 61.8% {hm(x['time'] + P5M)} | stop {stop:g} "
                  f"({basis}, {r / entry * 100:.2f}%) | target {target:g} ({target_r:.1f}R, {target_basis}) | trail from "
                  f"{c['trail_start_r']:g}R | US hours: "
                  f"{'yes' if us else 'no'}"
                  f" | fill {qty:g}/{xe['qty_intended']:g} @ {entry:g} (ref {xe['entry_ref']:g}, cap {xe['entry_cap']:g}, "
                  f"{xe['entry_children']} IOC, slippage {xe['entry_slip_pct']:+.3f}% = ${xe['entry_slip_usd']:.4f}"
                  + (", price-impact limit" if xe["liq_capped"] == "yes" else "") + ")"
                  f" | size: {size_txt}, impact limit {info['impact_qty']:g} | liq {liq:g}, loss if stopped "
                  f"${loss_usd:.2f} = {loss_pct:.1f}% of the book")
        t = {"mode": b.cfg["mode"], "book": BOOK, "side": side, "symbol": sym, "product_id": p["id"],
             "contracts": n, "cv": p["cv"], "tick": tick, "entry": entry, "stop": stop, "tp": target,
             "signal_close": level, "rsi": None, "strategy": "fib618", "strategy_name": strat_of(side),
             "extra": {"detail": detail, "level": level, "cap": cap, "r": r, "last_price": cand.get("ltp") or level,
                       "leg_origin": a["origin"], "leg_extreme": a["extreme"], "level_618": l618, "level_786": l786,
                       "leg_atr": round(a["leg_atr"], 2), "leg_pct": round(abs(a["extreme"] - a["origin"]) / a["origin"] * 100, 3),
                       "us_hours": us, "stop_basis": basis, "target_r": round(target_r, 2), "target_basis": target_basis,
                       "break_time": a["break_time"], "swing": a["swing"], "avg_body_4h_pct": a.get("avg_body_4h_pct"),
                       "target_qty": info["target_qty"], "impact_qty": info["impact_qty"], "sizing": c["sizing"],
                       "size_binding": info["binding"], "free_margin": round(free, 4), "equity": round(equity, 4)},
             "ob": None, "setup_time": a["break_time"], "opened_ts": int(now), "last_checked": int(now),
             "equity": equity, "protected": None, "stop_source": "fib", "exec": tx["exec"],
             "leverage": lev, "margin": info["margin"], "hard_stop": stop, "liq_price": liq,
             "loss_if_stopped_usd": round(loss_usd, 4), "loss_if_stopped_pct": round(loss_pct, 2),
             # 6 Dec 2026: no breakeven; trail from trail_start_r (stop at floor(best R) - 1 R), target capped
             "trail": True, "trail_r": 0, "stop_set": True, "touch_close": 0, "tc_low": entry, "tc_high": entry,
             "be_r": 0, "trail_start_r": c["trail_start_r"], "best_r": 0.0, "exit_rules": 2}
        if c["sizing"] == "full":
            R.record_leftover(b.book(BOOK), xe["liq_capped"], free, info["margin"], sym, now)
        else:                                            # risk sizing: the unused margin stays tradable
            R.record_leftover(b.book(BOOK), "yes", free, info["margin"], sym, now)
        b.finish_entry(t, info, now)
        t["risk0"] = t["r_entry"] = r                     # 1R = entry -> stop at entry, never changed
        b.save_state()
        self.ev("FIB_ENTRY", side, symbol=sym, entry=entry, level=level, stop=stop, stop_basis=basis, target=target,
                target_r=round(target_r, 2), target_basis=target_basis, leg_atr=round(a["leg_atr"], 2), us_hours=us, margin_usd=round(info["margin"], 2))
        return None

    # ---- 6 Dec 2026: the capped target and the trail for trades opened before ----
    def upgrade_open(self, now):
        """Once at startup: every open FIB trade without exit_rules 2 gets the 5R target cap, the trail (from its best R
        since entry, on 1m candles) and no breakeven; one already past its new stop / target exits at market."""
        b, c = self.b, self.c
        for _, t in list(b.open_trades()):
            if t.get("strategy") != "fib618" or t.get("exit_rules") == 2:
                continue
            try:
                self.upgrade_one(t, now)
            except Exception:  # noqa: BLE001
                log.exception("FIB 61.8 exit-rule upgrade of %s failed", t.get("symbol"))

    def candles_since(self, sym, start, now):
        """Closed 1m candles from start to now (paged, 1499 per call)."""
        out, end = [], int(now)
        while True:
            cs = [x for x in self.b.data.candles(sym, "1m", 1499, end) if start <= x["time"] and x["time"] + 60 <= now]
            new = [x for x in cs if not out or x["time"] < out[0]["time"]]
            out = new + out
            if len(cs) < 1400 or not new:
                return out
            end = new[0]["time"] - 1

    def upgrade_one(self, t, now):
        b, c = self.b, self.c
        side, sym, e, tick = t["side"], t["symbol"], t["entry"], t["tick"]
        r = t.get("r_entry") or t.get("risk0")
        ex = t.setdefault("extra", {})
        old_tp, old_stop = t.get("tp"), t["stop"]
        tp, basis = target_for(side, e, r, ex.get("leg_extreme") or old_tp, tick, c["target_max_r"])
        cs = self.candles_since(sym, int(t["opened_ts"]) // 60 * 60, now)
        best = best_r(side, e, r, cs)
        t.update(tp=tp, trail=True, trail_start_r=c["trail_start_r"], be_r=0, best_r=round(best, 4), exit_rules=2,
                 last_checked=int(now) // 60 * 60)
        ex.update(target_basis=basis, target_r=round(abs(tp - e) / r, 2), orig_target=old_tp)
        k = trail_r(best, c["trail_start_r"])
        if k > t.get("trail_r", 0):
            b.apply_trail(t, k)
        b.save_state()
        self.ev("FIB_EXIT_RULES", side, symbol=sym, entry=e, stop=t["stop"], orig_stop=t.get("orig_stop"),
                target=tp, orig_target=old_tp, best_r=round(best, 2), trail_r=t.get("trail_r", 0))
        log.info("FIB 61.8 %s %s: target %s -> %s (%s), best %.2fR, stop %s -> %s", sym, side, old_tp, tp, basis, best,
                 old_stop, t["stop"])
        px = b.last_price(sym)
        if not px:
            return
        short = side == "short"
        if (px >= t["stop"]) if short else (px <= t["stop"]):
            why = "TRAIL_STOP" if t.get("trail_r") else "STOP_LOSS"
        elif (px <= tp) if short else (px >= tp):
            why = "TARGET"
        else:
            return
        b.close_trade(t, {"reason": why, "price": px, "ts": int(now), "estimated": False})

    # ---- candidates.csv ----
    def candidate(self, a, x, now, taken, reason, cand=None):
        try:
            cand = cand or {}
            ltp, level = cand.get("ltp"), (x or {}).get("close")
            l618, l786 = levels(a["side"], a["origin"], a["extreme"])
            lo, hi = sorted((a["origin"], a["extreme"]))
            row = {"time": datetime.fromtimestamp(now, IST).strftime("%Y-%m-%d %H:%M:%S"), "bot": "binance-bot",
                   "book": book_of(a["side"]), "strategy": strat_of(a["side"]), "symbol": a["symbol"],
                   "side": a["side"].upper(), "check": "5m close back at the 61.8% level",
                   "taken": "yes" if taken else "no", "reason": reason, "range_low": lo, "range_high": hi,
                   "level": level, "ltp": ltp, "distance_pct": round(R.dist_pct(ltp, level), 4) if ltp and level else None,
                   "candle_open": (x or {}).get("open"), "ref_time": ist(a["break_time"]), "ref_price": a["swing"],
                   "move_pct": round(abs(a["extreme"] - a["origin"]) / a["origin"] * 100, 3),
                   "candle_colour": ("green" if x["close"] > x["open"] else "red") if x else None,
                   "stop_used": cand.get("stop_used"),
                   "stop_pct": round(cand["stop_pct"], 3) if cand.get("stop_pct") is not None else None,
                   "size": cand.get("size"), "vol24h_usdt": round(a["vol24h"]) if a.get("vol24h") else None,
                   "rank_by": "volume", "r_pct": cand.get("r_pct"), "level_618": round(l618, 10),
                   "level_786": round(l786, 10), "target": a["extreme"], "leg_atr": round(a["leg_atr"], 2),
                   "us_hours": "yes" if us_hours(now) else "no"}
            xe = cand.get("exec") or {}
            row.update({k: xe.get(k) for k in ("depth5_qty", "liq_cap_qty", "liq_capped", "entry_ref", "entry_cap",
                                               "entry_avg", "entry_slip_pct", "entry_children", "qty_intended",
                                               "qty_filled")})
            if not xe.get("entry_cap") and cand.get("entry_cap"):
                row["entry_cap"] = cand["entry_cap"]
            row["entry_slip_money"] = xe.get("entry_slip_usd")
            row.update({k: cand.get(k) for k in ("free_margin", "target_qty", "impact_qty", "hard_stop", "liq_price",
                                                 "loss_pct_if_stopped")})
            path = os.path.join(self.b.cfg["data_dir"], "candidates.csv")
            new = not os.path.exists(path)
            with open(path, "a", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=R.CAND_COLS, extrasaction="ignore")
                if new:
                    w.writeheader()
                w.writerow({k: ("" if v is None else v) for k, v in row.items()})
        except Exception as ex:  # noqa: BLE001
            log.warning("candidates.csv (FIB 61.8): %s", ex)

    def status_lines(self):
        arm = sorted(self.st["armed"].values(), key=lambda a: -(a.get("vol24h") or 0))
        n_l = sum(1 for a in arm if a["side"] == "long")
        return ([f"FIB 61.8 LONG / SHORT: armed {n_l} / {len(arm) - n_l}"
                 + (f" | last 1h check {hm(self.st['last_hour'])}" if self.st["last_hour"] else "")]
                + [f"  {a['symbol']} {a['side']} {leg_text(a)}, until {hm(a['expires'])}" for a in arm[:6]])

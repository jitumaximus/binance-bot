"""
NSE4: the four fyers-bot (NSE) books on Binance USDT-M perpetuals (8 Dec 2026). PAPER ONLY (refuses live, like
rsi1h.py). Started by bot.py when NSE4_ENABLED=1 (default) in paper mode on EXCHANGE=binance. Four own $100 books:
1H BREAKOUT, 1H BREAKDOWN, 2H RSI SHORT, 2H RSI LONG. Same rules as ~/fyers_bot (config.py, strategy.py, bot.py)
unless listed here; no opening (09:19:30) check, no standby list, no entry window and no square-off: 24/7, a trade
ends only on its stop, breakeven stop, trail or target.

UNIVERSE  the top NSE4_TOP_N (400) TRADING USDT perpetuals by the previous UTC day's quote volume (1d klines, refreshed
          after each UTC midnight), stablecoins / pegged tokens out by name (EXCLUDE_PEGGED, base asset starting /
          ending with USD) and by behaviour (average body of the last 24 UTC 4h candles < MIN_AVG_BODY_PCT 0.3%,
          checked every 2 h), 24h quote volume >= NSE4_MIN_VOL ($500k, checked hourly).
DAY       starts at the US open, 09:30 New York (DST aware: 20:00 IST in winter, 19:00 IST in summer), every day. It is
          the day of the trend-day check and of the daily loss limit (NSE4_DAILY_LOSS_PCT 50%: no new entries in a
          book once its balance is 50% below its balance at the day's start).
SIZE      5x isolated (NSE4_LEVERAGE): all free margin x 5, capped by the price-impact limit (average fill within
          MAX_IMPACT_PCT 0.05% of the best price); capped IOC entry (children 1 tick apart, cap ENTRY_SLIP_CAP_PCT 0.1%,
          one retry, keep what filled); exits at market. One trade per book; a 2nd / 3rd only from the leftover of an
          impact-capped entry (>= MIN_TRADE_MARGIN_PCT 25% of the book, max NSE4_MAX_OPEN 3); a coin never twice in
          the same book. The liquidation price must be beyond the stop.
EXITS     stop never more than NSE4_MAX_STOP_PCT (2%) from the entry (= the NSE 10%-of-account cap at 5x); breakeven at
          1R; trail from 3R in whole R, 1R behind (3R -> stop at 2R, 4R -> 3R ...); 1R = the stop distance at entry.
          Stops, breakeven, trail and target on 1-minute candles (bot.check_exit_by_candles).
2H RSI SHORT  armed while the last CLOSED UTC 2h candle has RSI(14) > 70. 5m divergence (rsi1h.div_trigger): first
          peak = a RED 5m candle closing above EMA5 with its low above EMA5; within 45 min after it, at least 2
          candles between, a RED candle closes with a higher high and RSI(14, 5m) at least 3 points lower (reference
          = the highest peak in the window). Entry at the next candle's open (the check 8 s after the 5m close), only
          if the price is below that red candle's body high (its open). Stop 1 tick above its high, at least 0.5% from
          the entry, capped at 2%. No target. No new short on a coin until 30 min after its last short in this book
          closed. Several signals at one check: most extreme 2h RSI first.
2H RSI LONG   the mirror: armed while the last closed 2h RSI(14) < 30; 15m divergence on GREEN candles with their high
          below EMA5, window 120 min; entry only above the green candle's body low (its open); stop 1 tick below its
          low, at least 0.5%, capped at 2%. No target, no cooldown.
1H BREAKOUT / 1H BREAKDOWN  range = the last 3 CLOSED UTC 1h candles whose BODIES span <= 1% of the body low (break
          levels = body high / body low; stops from the wicks). At minute 12 of every 15m candle: LTP above the body
          high and the 15m candle green so far -> LONG (1H BREAKOUT), stop 1 tick below the wicks' low; LTP below the
          body low and the 15m candle red so far -> SHORT (1H BREAKDOWN), stop 1 tick above the wicks' high; stop
          capped at 2%. Trend-day check at entry: the day's open (US open) within 0.1% of the day's low so far (long)
          / high so far (short): no target, trail; else a 2R target (exit TARGET), breakeven at 1R. Several breaks at
          one check: highest 24h volume first.
LOG       events NSE4_UNIVERSE, NSE4_EXCLUDED, NSE4_ARMED (2h RSI), NSE4_RANGE (1h range), NSE4_SIGNAL, NSE4_SKIP,
          NSE4_ENTRY, NSE4_DAILY_LIMIT; candidates.csv rows (divergence candles and RSI values, range, 15m check,
          trend-day result, stop basis); every trade carries us_hours (09:30-16:00 New York, weekdays) and us_day.
"""
import csv
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import alerts as A
import retrace4h as X
import rsi1h as R

log = logging.getLogger("bot")
IST = ZoneInfo("Asia/Kolkata")
NY = ZoneInfo("America/New_York")
P1H, P2H, P5M, P15M, P1D = 3600, 7200, 300, 900, 86400
BO_LONG, BO_SHORT, RSI_SHORT, RSI_LONG = "1H BREAKOUT", "1H BREAKDOWN", "2H RSI SHORT", "2H RSI LONG"
BOOKS = (BO_LONG, BO_SHORT, RSI_SHORT, RSI_LONG)
N_2H = 98                  # 2h candles for RSI(14) (weight 1) and 24 UTC 4h bodies
N_DIV = 98                 # 5m / 15m candles for the divergence check
STRATEGY = "nse4"
# 15 Dec 2026: manual-trading alerts (alerts.py, shared with the fyers-bot): every valid signal of the four books, also
# when the paper book is busy. Entry = the price now; stop / target as the book sets them; valid 15 min or 0.5% beyond
# the entry; status followed 24 h (alerts_status.json). Telegram /alerts on|off, /alerts crypto on|off.
ALERTS_SETTINGS = os.path.expanduser("~/.bot_alerts.json")
ALERT_VALID_MIN = 15
ALERT_VALID_MOVE_PCT = 0.005
ALERT_WATCH_H = 24
# would-be trade of every alert (alerts.Outcomes -> alert_outcomes.csv): the paper-book exits on 1m klines, max 24 h,
# taker fee x 1.18 per side and the NSE4 books' average slippage (trades.csv, 15 Dec: entry 0.017%, stop exits 0.033%
# beyond the level, other exits 0.017%); size = the alert's notional
OUTCOME_SLIPS = (0.00017, 0.00033, 0.00017)
# 15 Dec 2026: the four books are RETIRED as paper books (no new paper trades; history kept, shown as retired on the
# website); their scans keep running for the alerts. Open trades in them are closed at market once at the next start
# ("MANUAL CLOSE (retire)"). NSE4_RETIRED (comma list of book names, "none" = none) overrides; default all four.
_ret = os.getenv("NSE4_RETIRED", "").strip()
RETIRED = () if _ret.lower() == "none" else tuple(x.strip() for x in _ret.split(",") if x.strip()) if _ret else BOOKS
OUTCOME_EVERY_S = 60


def load_cfg(env=None):
    e = os.environ if env is None else env
    c = R.load_cfg(env)

    def f(k, d):
        try:
            return float(e.get(k, d))
        except (TypeError, ValueError):
            return float(d)
    xc = X.load_cfg(env)
    c.update(exclude_pegged=xc["exclude_pegged"], min_avg_body_pct=xc["min_avg_body_pct"])
    c.update(enabled=str(e.get("NSE4_ENABLED", "1")).strip().lower() in ("1", "true", "yes", "on"),
             start_balance=f("NSE4_START_BALANCE", 100), leverage=f("NSE4_LEVERAGE", 5),
             max_open=int(f("NSE4_MAX_OPEN", 3)), top_n=int(f("NSE4_TOP_N", 400)), min_vol=f("NSE4_MIN_VOL", 500_000),
             max_stop_pct=f("NSE4_MAX_STOP_PCT", 0.02), rsi_min_stop_pct=f("NSE4_RSI_MIN_STOP_PCT", 0.005),
             range_pct=f("NSE4_RANGE_PCT", 0.01), check_minute=f("NSE4_CHECK_MINUTE", 12),
             open_tol=f("NSE4_OPEN_EXTREME_TOL", 0.001), rr=f("NSE4_RISK_REWARD", 2), be_r=f("NSE4_BE_R", 1),
             trail_start_r=f("NSE4_TRAIL_START_R", 3), daily_loss=f("NSE4_DAILY_LOSS_PCT", 50) / 100.0,
             overbought=f("NSE4_OVERBOUGHT", 70), oversold=f("NSE4_OVERSOLD", 30),
             short_window=f("NSE4_SHORT_WINDOW_MIN", 45), long_window=f("NSE4_LONG_WINDOW_MIN", 120),
             min_gap=int(f("NSE4_MIN_GAP", 2)), min_rsi_diff=f("NSE4_MIN_RSI_DIFF", 3),
             cooldown_short_min=f("NSE4_SHORT_COOLDOWN_MIN", 30), check_delay=f("NSE4_CHECK_DELAY_SEC", 8),
             fetch_workers=int(f("NSE4_FETCH_WORKERS", 4)))
    return c


# ---------------- pure rules (unit-tested) ----------------
def us_day_start(ts):
    """The last 09:30 New York (DST aware) at or before ts: the start of the bot's day."""
    d = datetime.fromtimestamp(ts, NY)
    day = d.date() if (d.hour, d.minute) >= (9, 30) else d.date() - timedelta(days=1)
    return int(datetime(day.year, day.month, day.day, 9, 30, tzinfo=NY).timestamp())


def us_day_key(ts):
    return datetime.fromtimestamp(us_day_start(ts), NY).strftime("%Y-%m-%d")


def us_hours(ts):
    d = datetime.fromtimestamp(ts, NY)
    return d.weekday() < 5 and (9, 30) <= (d.hour, d.minute) < (16, 0)


def ist(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%Y-%m-%d %H:%M")


def hm(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%d %b %H:%M")


def arm_side(rsi, overbought=70, oversold=30):
    if rsi is None:
        return None
    return "short" if rsi > overbought else "long" if rsi < oversold else None


def avg_body_4h(c2h, n=24):
    """Average |close - open| / close of the last n complete UTC 4h candles built from 2h candles, or None."""
    groups = {}
    for x in c2h:
        groups.setdefault(x["time"] // 14400, []).append(x)
    full = [sorted(g, key=lambda x: x["time"]) for _, g in sorted(groups.items()) if len(g) == 2]
    if len(full) < n:
        return None
    bodies = [abs(g[-1]["close"] - g[0]["open"]) / g[-1]["close"] for g in full[-n:] if g[-1]["close"] > 0]
    return sum(bodies) / len(bodies) if bodies else None


def body_range(c1h, max_pct=0.01):
    """fyers strategy.consolidation_range: the last 3 CLOSED 1h candles whose BODIES span <= max_pct of the body low.
    Returns {"high", "low" (break levels), "wick_high", "wick_low" (stops), "pct", "from", "to"} or None."""
    if len(c1h) < 3:
        return None
    last = c1h[-3:]
    top = max(max(x["open"], x["close"]) for x in last)
    bot = min(min(x["open"], x["close"]) for x in last)
    if bot <= 0:
        return None
    pct = (top - bot) / bot
    if pct > max_pct + 1e-12:
        return None
    return {"high": top, "low": bot, "wick_high": max(x["high"] for x in last), "wick_low": min(x["low"] for x in last),
            "pct": pct, "from": last[0]["time"], "to": last[-1]["time"]}


def range_pct(c1h):
    """The body span of the last 3 candles (share of the body low), for the skip log."""
    last = c1h[-3:]
    top = max(max(x["open"], x["close"]) for x in last)
    bot = min(min(x["open"], x["close"]) for x in last)
    return (top - bot) / bot if bot > 0 else None


def breakout_sig(rng, c15_open, ltp):
    """fyers strategy.breakout_trigger (minute 12 of the forming 15m candle)."""
    if not (rng and ltp and c15_open):
        return None
    if ltp > c15_open and ltp > rng["high"]:
        return {"side": "long", "stop_ref": rng["wick_low"]}
    if ltp < c15_open and ltp < rng["low"]:
        return {"side": "short", "stop_ref": rng["wick_high"]}
    return None


def beyond(side, rng, px):
    """How far px is beyond the broken edge (share of the edge); > 0 = outside the range in that direction."""
    return (px - rng["high"]) / rng["high"] if side == "long" else (rng["low"] - px) / rng["low"]


def open_at_extreme(side, day_open, day_high, day_low, tol=0.001):
    """Trend-day check: short: the day's open ~ the day's high so far; long: open ~ day low. (ok, gap share)."""
    if not day_open:
        return False, None
    gap = (day_high - day_open) / day_open if side == "short" else (day_open - day_low) / day_open
    return gap <= tol + 1e-12, gap


def stop_for(side, stop_ref, entry, tick, min_pct=0.0, max_pct=0.02):
    """1 tick beyond stop_ref (the divergence candle / the range wicks), widened to min_pct, capped at max_pct.
    Returns (stop, candle_stop, basis): basis "candle" / "wicks", f"min {min_pct}" or f"{max_pct} cap"."""
    if side == "short":
        candle = R.round_tick(stop_ref + tick, tick, "up")
        lo = R.round_tick(entry * (1 + min_pct), tick, "up") if min_pct else None
        cap = R.round_tick(entry * (1 + max_pct), tick, "down")
        if lo is not None and candle < lo:
            stop, basis = lo, f"min {min_pct * 100:g}%"
        else:
            stop, basis = candle, "candle"
        if stop > cap:
            stop, basis = cap, f"{max_pct * 100:g}% cap"
        return stop, candle, basis
    candle = R.round_tick(stop_ref - tick, tick, "down")
    lo = R.round_tick(entry * (1 - min_pct), tick, "down") if min_pct else None
    cap = R.round_tick(entry * (1 - max_pct), tick, "up")
    if lo is not None and candle > lo:
        stop, basis = lo, f"min {min_pct * 100:g}%"
    else:
        stop, basis = candle, "candle"
    if stop < cap:
        stop, basis = cap, f"{max_pct * 100:g}% cap"
    return stop, candle, basis


def target_for(side, entry, r, tick, rr=2.0):
    return R.round_tick(entry + rr * r, tick, "nearest") if side == "long" else R.round_tick(entry - rr * r, tick, "nearest")


def daily_limit_hit(bk, pct=0.5):
    d = bk.get("us_day") or {}
    start = d.get("start")
    return bool(start) and bk["balance"] <= start * (1 - pct) + 1e-9


def rank_rsi(sigs, side):
    """Most extreme 2h RSI first (shorts highest, longs lowest)."""
    return sorted(sigs, key=lambda s: -s["rsi2h"] if side == "short" else s["rsi2h"])


def book_of(kind, side):
    if kind == "bo":
        return BO_LONG if side == "long" else BO_SHORT
    return RSI_LONG if side == "long" else RSI_SHORT


class Nse4:
    def __init__(self, bot, cfg=None):
        self.b, self.c = bot, cfg or load_cfg()
        self.st = bot.state.setdefault("nse4", {})
        for k, v in (("arms", {}), ("ranges", {}), ("quiet", {}), ("universe", {}), ("cooldown", {}),
                     ("last_hour", 0), ("last_5m", 0), ("last_15m", 0), ("last_bo", 0), ("excluded_day", "")):
            self.st.setdefault(k, v)
        self.prods_map, self.prods_ts = {}, 0.0
        self.pegged = []
        self.need_2h = True                      # the first hourly job after a start also fetches the 2h candles
        self.ujob = self.hjob = self.j5 = self.j15 = None
        self.upool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="nse4-uni")
        self.hpool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="nse4-1h")
        self.mpool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="nse4-div")
        self.lock = threading.Lock()
        # 16 Dec 2026: confidence score per alert (confidence.py) from the live outcomes resolved before it
        self.alerts = A.Alerts(bot.tg.send, bot.cfg["data_dir"], "crypto", ALERTS_SETTINGS, 8, conf="crypto",
                               direction=self.btc_direction, outcomes=lambda: self.outcomes.rows.values())
        self.btc_dir = (0.0, "")
        self.alert_seen, self.alert_track_t = set(), 0.0
        fee = bot.cfg.get("fee_pct_per_side", 0.05) / 100.0 * 1.18
        self.outcomes = A.Outcomes(bot.cfg["data_dir"], lambda side, e, x, q, sym=None: fee * (e + x) * q,
                                   lambda a: float(a.get("size") or 0) / a["entry"] if a.get("entry") else 0.0,
                                   lambda a: a["time_ts"] + ALERT_WATCH_H * 3600, OUTCOME_SLIPS)
        # 17 Dec 2026: following each alert's would-be trade (1m klines for every alerted coin every 5 min) is OFF by
        # default: it was most of the bot's CPU on a throttled box. NSE4_ALERT_OUTCOMES=1 switches it back on. Alerts,
        # their scan and their Telegram messages don't depend on it; alert_outcomes.csv keeps what was recorded.
        self.outcomes_on = str(os.environ.get("NSE4_ALERT_OUTCOMES", "0")).strip().lower() in ("1", "true", "yes", "on")
        self.opool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="nse4-out")
        self.ojob, self.outcome_t = None, 0.0
        self.retire_closed = False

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
        u = self.st.get("universe") or {}
        return (f"\nNSE4 books [PAPER]: {', '.join(BOOKS)} - ${c['start_balance']:g} each, {c['leverage']:g}x isolated, "
                f"all free margin within the {c['max_impact'] * 100:g}% impact limit (2nd / 3rd trade only from an "
                f"impact-capped entry's leftover, max {c['max_open']}) | universe: top {c['top_n']} by the previous UTC "
                f"day's quote volume ({len(u.get('symbols') or [])} on {u.get('day') or '-'}), 24h vol >= "
                f"${c['min_vol'] / 1e3:,.0f}k, no stablecoins / pegged | stop <= {c['max_stop_pct'] * 100:g}%, BE "
                f"{c['be_r']:g}R, trail from {c['trail_start_r']:g}R | day from 09:30 New York, daily loss limit "
                f"{c['daily_loss'] * 100:g}% | 2H RSI >{c['overbought']:g} short (5m divergence, {c['short_window']:g} "
                f"min) / <{c['oversold']:g} long (15m, {c['long_window']:g} min), no target | 1H range <= "
                f"{c['range_pct'] * 100:g}% (bodies), checked at minute {c['check_minute']:g} of each 15m candle; "
                f"trend day -> trail, else {c['rr']:g}R target | 24/7, no square-off")

    def ev(self, kind, book, side, **kw):
        self.b.event(kind, book=book, strategy=book, side=side, **kw)

    # ---- universe ----
    def base_universe(self):
        """TRADING USDT perpetuals with 24h quote volume >= min_vol, pegged names out (2 light requests)."""
        uni = R.Rsi1h.universe(self)                     # uses self.b.data and self.c["min_vol"]
        names = self.c["exclude_pegged"]
        self.pegged = sorted(s for s in uni if X.is_pegged(s, names))
        return {s: p for s, p in uni.items() if s not in set(self.pegged)}

    def prev_day_volume(self, sym, day0):
        """Quote volume of the UTC day starting at day0 (1d kline), or None."""
        d = self.b.data.request("GET", "/fapi/v1/klines", params={"symbol": sym, "interval": "1d", "limit": 3})
        for k in d or []:
            if int(k[0]) // 1000 == day0:
                return float(k[7])
        return None

    def build_universe(self, now):
        """Worker thread: the top N by the previous UTC day's quote volume."""
        base = self.base_universe()
        day0 = int(now) // P1D * P1D - P1D

        def one(sym):
            for _ in range(2):
                try:
                    return sym, self.prev_day_volume(sym, day0)
                except Exception:  # noqa: BLE001
                    time.sleep(1)
            return sym, None
        vols = {}
        with ThreadPoolExecutor(max_workers=max(1, self.c["fetch_workers"])) as ex:
            for sym, v in ex.map(one, sorted(base)):
                if v is not None:
                    vols[sym] = v
        top = sorted(vols, key=lambda s: -vols[s])[:self.c["top_n"]]
        return {"day": datetime.fromtimestamp(day0, ZoneInfo("UTC")).strftime("%Y-%m-%d"), "built": int(now),
                "symbols": top, "qvol": {s: round(vols[s]) for s in top}, "base": len(base), "pegged": self.pegged}

    def on_universe(self, u):
        self.st["universe"] = u
        self.prods_ts = 0.0
        self.b.save_state()
        self.b.event("NSE4_UNIVERSE", day=u["day"], symbols=len(u["symbols"]), candidates=u["base"],
                     min_qvol=min(u["qvol"].values()) if u["qvol"] else None)
        log.info("NSE4 universe for %s: top %d of %d by quote volume", u["day"], len(u["symbols"]), u["base"])

    def prods(self):
        """symbol -> product (id, tick, cv, min_notional, vol24h) of today's top list, 24h vol >= min_vol now.
        Reloaded hourly (2 light requests)."""
        syms = set((self.st.get("universe") or {}).get("symbols") or [])
        if syms and (not self.prods_map or time.time() - self.prods_ts > 3000):
            try:
                base = self.base_universe()
                self.prods_map = {s: p for s, p in base.items() if s in syms}
                self.prods_ts = time.time()
            except Exception:  # noqa: BLE001
                log.exception("NSE4 universe load failed")
        return self.prods_map

    def log_excluded(self, now):
        day = datetime.fromtimestamp(now, IST).strftime("%Y-%m-%d")
        if self.st.get("excluded_day") == day or not self.st.get("universe"):
            return
        self.st["excluded_day"] = day
        quiet = sorted(self.st["quiet"])
        log.info("NSE4 excluded as stablecoin / pegged: by name %s; too quiet (4h body < %g%%) %s",
                 ", ".join(self.pegged) or "none", self.c["min_avg_body_pct"] * 100, ", ".join(quiet) or "none")
        self.b.event("NSE4_EXCLUDED", by_name=self.pegged, too_quiet=quiet,
                     rule=f"EXCLUDE_PEGGED / base asset starting or ending with USD; average 24 x 4h body < "
                          f"{self.c['min_avg_body_pct'] * 100:g}%")

    # ---- the day (US open) and the daily loss limit ----
    def roll_day(self, now):
        key = us_day_key(now)
        for name in BOOKS:
            bk = self.b.state["books"].get(name)
            if bk is not None and (bk.get("us_day") or {}).get("key") != key:
                bk["us_day"] = {"key": key, "start": round(bk["balance"], 4), "hit": False}

    def on_close(self, t, res):
        """bot.close_trade hook: the 2H RSI SHORT cooldown; the daily loss limit notice."""
        if t["book"] == RSI_SHORT:
            self.st["cooldown"][t["symbol"]] = int(res["ts"])
            cut = res["ts"] - 86400
            self.st["cooldown"] = {k: v for k, v in self.st["cooldown"].items() if v >= cut}
        bk = self.b.book(t["book"])
        d = bk.get("us_day") or {}
        if daily_limit_hit(bk, self.c["daily_loss"]) and not d.get("hit"):
            d["hit"] = True
            self.ev("NSE4_DAILY_LIMIT", t["book"], t["side"], balance=round(bk["balance"], 4), day_start=d.get("start"),
                    day=d.get("key"))
            self.b.tg.send(f"[{t['book']}] daily loss limit ({self.c['daily_loss'] * 100:g}%) reached: balance "
                           f"${bk['balance']:.2f} vs ${d.get('start', 0):.2f} at the day's start (09:30 New York). "
                           f"No new entries in this book until the next US open.")

    # ---- schedule (main loop, every ~2 s) ----
    def btc_direction(self):
        """Alert confidence band: BTCUSDT now vs 24 h ago ("up" / "down"), from 5m klines; cached 60 s."""
        now = time.time()
        if now - self.btc_dir[0] < 60:
            return self.btc_dir[1]
        cs = self.b.data.candles("BTCUSDT", "5m", 289, now)
        d = ""
        ago = [c for c in cs or [] if c["time"] >= now - 86400 - 300]   # the 5m candle around 24 h ago
        if len(ago) >= 280:
            then, last = float(ago[0]["open"]), float(ago[-1]["close"])
            d = "up" if last >= then else "down"
        self.btc_dir = (now, d)
        return d

    def alerts_on(self):
        return self.alerts.enabled()

    def alert_tick(self, now):
        """Telegram flush (alerts of one minute go out together) + live status every 15 s from the shared prices."""
        self.alerts.flush()
        if self.outcomes_on:
            self.outcome_tick(now)
        if now - self.alert_track_t < 15:
            return
        self.alert_track_t = now
        live = self.outcomes_on and any(r.get("status") == "live" for r in self.outcomes.rows.values())
        if self.alerts.watched(now) or live:
            try:
                px = self.b.all_prices(max_age=10)
                self.alerts.track(px, now=now)
                if live:
                    self.outcomes.mark(px, now)
                    self.outcomes.save()
            except Exception as ex:  # noqa: BLE001
                log.warning("NSE4 alert status prices: %s", ex)

    def outcome_tick(self, now):
        """Every OUTCOME_EVERY_S: the would-be trades not finished yet, on 1m klines fetched in a worker thread."""
        if self.ojob is not None:
            if not self.ojob.done():
                return
            job, self.ojob = self.ojob, None
            try:
                due, candles = job.result()
                n = sum(self.outcomes.update(a, candles.get(a["symbol"]) or [], now) is not None for a in due)
                self.outcomes.save()
                log.info("NSE4 alert outcomes: %d of %d alerts updated (%d symbols)", n, len(due), len(candles))
            except Exception:  # noqa: BLE001
                log.exception("NSE4 alert outcomes failed")
            return
        if now - self.outcome_t < OUTCOME_EVERY_S:
            return
        self.outcome_t = now
        due = self.outcomes.due(list(self.alerts.live.values()))
        if due:
            self.ojob = self.opool.submit(self.fetch_outcome_candles, due, now)

    def fetch_outcome_candles(self, due, now):
        first = {}
        for a in due:
            first[a["symbol"]] = min(first.get(a["symbol"], now), a["time_ts"])
        out = {}
        for sym, t0 in first.items():
            n = min(1499, int((now - t0) // 60) + 3)
            try:
                cs = self.b.data.candles(sym, "1m", n, now)
            except Exception as ex:  # noqa: BLE001
                log.warning("NSE4 alert outcome klines %s: %s", sym, ex)
                continue
            out[sym] = [{"t": int(x["time"]), "o": float(x["open"]), "h": float(x["high"]), "l": float(x["low"]),
                         "c": float(x["close"])} for x in cs]
        return due, out

    def alert(self, book, side, sym, stop_ref, min_stop, trail, now, rank, key, px, detail):
        """One manual-trading alert (alerts.py). trail None = 1H books: trend-day check (no target on a trend day,
        else the 2R target). Size = the book's balance x leverage (its sizing before the impact limit). Never raises."""
        try:
            if (book, sym, str(key)) in self.alert_seen or not px:
                return
            p = self.prods().get(sym)
            if not p:
                return
            tick, c = p["tick"], self.c
            stop, _, basis = stop_for(side, stop_ref, px, tick, min_stop, c["max_stop_pct"])
            if (stop >= px) if side == "long" else (stop <= px):
                return
            self.alert_seen.add((book, sym, str(key)))
            if trail is None:
                try:
                    td = self.trend_day(sym, side, now, px)
                except Exception:  # noqa: BLE001
                    td = None
                trail = bool(td and td[0])
            r = abs(px - stop)
            tp = None if trail else target_for(side, px, r, tick, c["rr"])
            bal, lev = self.b.book(book)["balance"], c["leverage"]
            notional = bal * lev
            mv = ALERT_VALID_MOVE_PCT
            t = datetime.fromtimestamp(now, IST)
            self.alerts.add({
                "id": f"{t:%Y%m%d-%H%M%S}-{sym}-{''.join(w[0] for w in book.split())}", "time": t, "bot": "crypto",
                "strategy": book, "symbol": sym, "side": side.upper(), "entry": px, "stop": stop, "target": tp,
                "stop_pct": round(r / px * 100, 2), "size": round(notional, 2),
                "size_note": f"${notional:,.0f} notional (book ${bal:,.2f} x {lev:g}x) ≈ {notional / px:.4g} "
                             f"{sym.replace('USDT', '')}",
                "valid_until": t + timedelta(minutes=ALERT_VALID_MIN), "valid_move_pct": mv * 100,
                "invalid_above": R.round_tick(px * (1 + mv), tick, "nearest") if side == "long" else None,
                "invalid_below": R.round_tick(px * (1 - mv), tick, "nearest") if side == "short" else None,
                "watch_until": t + timedelta(hours=ALERT_WATCH_H), "rank": rank, "detail": (detail or "")[:240]})
        except Exception as ex:  # noqa: BLE001
            log.warning("NSE4 alert %s %s: %s", book, sym, ex)

    def alert_rsi(self, sig, rank, now):
        """2H RSI books: alert only while the entry check passes (price beyond the divergence candle's open)."""
        if not self.alerts_on():
            return
        try:
            px = self.b.all_prices(max_age=2).get(sig["symbol"]) or 0.0
        except Exception:  # noqa: BLE001
            return
        side = sig["side"]
        if not px or not (px < sig["div_open"] if side == "short" else px > sig["div_open"]):
            return
        self.alert(book_of("rsi", side), side, sig["symbol"], sig["stop_ref"], self.c["rsi_min_stop_pct"], True, now,
                   rank, sig["div_time"], px, f"2H RSI {sig['rsi2h']:.1f} | {sig['detail']}")

    def close_retired(self):
        """Once per start: open paper trades in retired books are closed at market."""
        self.retire_closed = True
        for name in RETIRED:
            for t in list(self.b.book_trades(name)):
                try:
                    msg = self.b.close_now(t, "MANUAL CLOSE (retire)")
                    log.info("NSE4 retired book %s: %s", name, msg)
                except Exception:  # noqa: BLE001
                    log.exception("NSE4 retire close %s %s failed", name, t.get("symbol"))
        self.b.save_state()

    def tick(self, now):
        if not self.retire_closed:
            self.close_retired()
        self.alert_tick(now)
        self.roll_day(now)
        u = self.st.get("universe") or {}
        day0 = int(now) // P1D * P1D - P1D
        want = datetime.fromtimestamp(day0, ZoneInfo("UTC")).strftime("%Y-%m-%d")
        if u.get("day") != want and self.ujob is None and now - u.get("tried", 0) >= 300 \
                and now >= int(now) // P1D * P1D + 60:
            u["tried"] = int(now)
            self.ujob = self.upool.submit(self.build_universe, now)
        if self.ujob is not None and self.ujob.done():
            job, self.ujob = self.ujob, None
            try:
                res = job.result()
                if res["symbols"]:
                    self.on_universe(res)
            except Exception:  # noqa: BLE001
                log.exception("NSE4 universe build failed")
        if not (self.st.get("universe") or {}).get("symbols"):
            return
        self.log_excluded(now)
        hour = int(now) // P1H * P1H
        if hour != self.st["last_hour"] and now >= hour + self.c["check_delay"] and self.hjob is None:
            prods = self.prods()
            if prods:
                with2h = self.need_2h or hour % P2H == 0
                self.hjob = (hour, with2h, self.hpool.submit(self.scan_hour, sorted(prods), hour, with2h))
        if self.hjob is not None and self.hjob[2].done():
            h, with2h, fut = self.hjob
            self.hjob = None
            try:
                self.on_hour(now, h, fut.result(), with2h)
                if with2h:
                    self.need_2h = False
            except Exception:  # noqa: BLE001
                log.exception("NSE4 hourly scan failed")
        for side, per, key, attr in (("short", P5M, "last_5m", "j5"), ("long", P15M, "last_15m", "j15")):
            bnd = int(now) // per * per
            job = getattr(self, attr)
            if bnd != self.st[key] and now >= bnd + self.c["check_delay"] and job is None:
                syms = sorted(s for s, a in self.st["arms"].items() if a["side"] == side)
                setattr(self, attr, (bnd, self.mpool.submit(self.fetch_div, syms, side, bnd)))
            job = getattr(self, attr)
            if job is not None and job[1].done():
                setattr(self, attr, None)
                try:
                    self.on_div(now, side, job[0], job[1].result())
                except Exception:  # noqa: BLE001
                    log.exception("NSE4 %s divergence check failed", side)
        b15 = int(now) // P15M * P15M
        if b15 != self.st["last_bo"] and b15 + self.c["check_minute"] * 60 <= now < b15 + P15M:
            self.st["last_bo"] = b15
            try:
                self.check_breakouts(now, b15)
            except Exception:  # noqa: BLE001
                log.exception("NSE4 breakout check failed")
            self.b.save_state()

    # ---- fetching (worker threads) ----
    def closed(self, sym, res, count, end, period):
        """Closed candles ending at `end` (the last one starts at end - period), or None if not in yet."""
        for _ in range(2):
            try:
                cs = [x for x in self.b.data.candles(sym, res, count, end + 1) if x["time"] + period <= end]
            except Exception:  # noqa: BLE001
                time.sleep(1)
                continue
            if cs and cs[-1]["time"] == end - period:
                return cs
            time.sleep(2)
        return None

    def scan_hour(self, syms, hour, with2h):
        def one(sym):
            out = {}
            c1 = self.closed(sym, "1h", 4, hour, P1H)
            if c1:
                out["c1"] = c1[-3:]
            if with2h:
                end2 = hour // P2H * P2H
                c2 = self.closed(sym, "2h", N_2H, end2, P2H)
                if c2:
                    closes = [x["close"] for x in c2]
                    r = R.rsi_series(closes, self.c["rsi_len"])[-1] if len(c2) >= self.c["rsi_len"] + 20 else None
                    out.update(rsi=r, rsi_candle=c2[-1]["time"], body4h=avg_body_4h(c2))
            return sym, out
        res, errors = {}, 0
        with ThreadPoolExecutor(max_workers=max(1, self.c["fetch_workers"])) as ex:
            for sym, out in ex.map(one, syms):
                if not out:
                    errors += 1
                res[sym] = out
        return {"res": res, "errors": errors, "n": len(syms)}

    def fetch_div(self, syms, side, bnd):
        res, per = ("5m", P5M) if side == "short" else ("15m", P15M)
        out = {}

        def one(sym):
            return sym, self.closed(sym, res, N_DIV, bnd, per)
        with ThreadPoolExecutor(max_workers=max(1, self.c["fetch_workers"])) as ex:
            for sym, cs in ex.map(one, syms):
                if cs:
                    out[sym] = cs
        return out

    # ---- hourly: 2h RSI arms, 1h ranges ----
    def on_hour(self, now, hour, job, with2h):
        c = self.c
        arms, ranges, quiet = self.st["arms"], {}, self.st["quiet"]
        vol = {s: (p or {}).get("vol24h") for s, p in (self.prods() or {}).items()}
        n_arm_new = n_rng_new = 0
        if with2h:
            new_arms = {}
            for sym, out in job["res"].items():
                if "rsi" not in out:
                    if sym in arms:
                        new_arms[sym] = arms[sym]                 # 2h fetch failed: keep what we had
                    continue
                ab = out.get("body4h")
                if ab is not None and ab < c["min_avg_body_pct"]:
                    quiet[sym] = round(ab, 6)
                    continue
                quiet.pop(sym, None)
                side = arm_side(out["rsi"], c["overbought"], c["oversold"])
                if not side:
                    continue
                a = {"side": side, "rsi": round(out["rsi"], 2), "candle": out["rsi_candle"], "vol24h": vol.get(sym)}
                new_arms[sym] = a
                old = arms.get(sym)
                if not old or old.get("candle") != a["candle"] or old.get("side") != side:
                    n_arm_new += 1
                    self.ev("NSE4_ARMED", book_of("rsi", side), side, symbol=sym, rsi_2h=a["rsi"],
                            candle=ist(a["candle"]), closed=ist(a["candle"] + P2H),
                            rule=f"2h RSI(14) {'>' if side == 'short' else '<'} "
                                 f"{c['overbought'] if side == 'short' else c['oversold']:g}")
            self.st["arms"] = arms = new_arms
        old_r = self.st["ranges"]
        for sym, out in job["res"].items():
            if sym in quiet or "c1" not in out:
                continue
            rng = body_range(out["c1"], c["range_pct"])
            if not rng:
                continue
            rng["vol24h"] = vol.get(sym)
            ranges[sym] = rng
            if (old_r.get(sym) or {}).get("to") != rng["to"]:
                n_rng_new += 1
                self.b.event("NSE4_RANGE", book="1H BREAKOUT / 1H BREAKDOWN", symbol=sym, body_low=rng["low"],
                             body_high=rng["high"], wick_low=rng["wick_low"], wick_high=rng["wick_high"],
                             range_pct=round(rng["pct"] * 100, 3), candles=f"{ist(rng['from'])} - {ist(rng['to'])}")
        self.st["ranges"] = ranges
        self.st.update(last_hour=hour, n=job["n"], errors=job["errors"])
        self.b.save_state()
        n_s = sum(1 for a in arms.values() if a["side"] == "short")
        log.info("NSE4 %s close: %d symbols (%d errors)%s | 2H RSI armed short %d / long %d (%d new) | 1H ranges %d "
                 "(%d new) | too quiet %d", hm(hour), job["n"], job["errors"], " + 2h candles" if with2h else "", n_s,
                 len(arms) - n_s, n_arm_new, len(ranges), n_rng_new, len(quiet))

    # ---- every 5m / 15m close: divergence ----
    def on_div(self, now, side, bnd, res):
        c = self.c
        book = book_of("rsi", side)
        window = c["short_window"] if side == "short" else c["long_window"]
        tf = "5m" if side == "short" else "15m"
        sigs = []
        for sym, cs in res.items():
            a = self.st["arms"].get(sym)
            if not a or a["side"] != side:
                continue
            sig = R.div_trigger(cs, side, window, c["min_gap"], c["min_rsi_diff"], c["ema_len"], c["rsi_len"])
            if sig:
                sig.update(symbol=sym, rsi2h=a["rsi"], arm_candle=a["candle"], vol24h=a.get("vol24h"))
                sigs.append(sig)
        self.st["last_5m" if side == "short" else "last_15m"] = bnd
        for rank, sig in enumerate(rank_rsi(sigs, side), 1):
            self.ev("NSE4_SIGNAL", book, side, symbol=sig["symbol"], rsi_2h=sig["rsi2h"], rank=rank,
                    rank_by="most extreme 2h RSI", rsi_ref=sig["rsi_ref"], rsi_div=sig["rsi_div"],
                    rsi_gap=sig["rsi_gap"], div_candle=ist(sig["div_time"]), ref_candle=ist(sig["ref_time"]),
                    div_candle_open=sig["div_open"], stop_ref=sig["stop_ref"], detail=sig["detail"])
            cand = {"rank": rank}
            self.alert_rsi(sig, rank, now)
            why = self.enter_rsi(sig, now, cand)
            self.candidate_rsi(sig, book, f"{tf} close", now, cand, why)
        self.b.save_state()

    # ---- minute 12 of each 15m candle: 1h range breaks ----
    def check_breakouts(self, now, b15):
        ranges = self.st["ranges"]
        if not ranges:
            return
        try:
            prices = self.b.all_prices(max_age=0)
        except Exception as ex:  # noqa: BLE001
            log.warning("NSE4 breakout check: prices failed: %s", ex)
            return
        out = []
        for sym, rng in ranges.items():
            px = prices.get(sym)
            if not px:
                continue
            if px > rng["high"]:
                out.append((sym, "long", px))
            elif px < rng["low"]:
                out.append((sym, "short", px))
        out.sort(key=lambda x: -(ranges[x[0]].get("vol24h") or 0))     # highest 24h volume first
        rank = {"long": 0, "short": 0}
        for sym, side, px in out:
            rng, book = ranges[sym], book_of("bo", side)
            rank[side] += 1
            cand = {"rank": rank[side], "ltp": px}
            busy = self.busy(book, sym)
            alerting = self.alerts_on()             # 15 Dec 2026: a busy book still alerts a valid break
            if busy and not alerting:
                self.candidate_bo(sym, side, rng, now, cand, busy, colour="not checked")
                continue
            try:
                c15 = [x for x in self.b.data.candles(sym, "15m", 2, now) if x["time"] == b15]
            except Exception as ex:  # noqa: BLE001
                self.candidate_bo(sym, side, rng, now, cand, (f"15m candle lookup failed: {str(ex)[:80]}", "no candle"))
                continue
            if not c15:
                self.candidate_bo(sym, side, rng, now, cand, ("15m candle not available", "no candle"))
                continue
            o15 = c15[0]["open"]
            cand["candle_open"] = o15
            sig = breakout_sig(rng, o15, px)
            colour = "green" if px > o15 else "red" if px < o15 else "flat"
            if not sig or sig["side"] != side:
                self.candidate_bo(sym, side, rng, now, cand,
                                  (f"15m candle {colour} so far (open {o15:g}, LTP {px:g}): no "
                                   f"{'breakout' if side == 'long' else 'breakdown'}", "15m colour"), colour=colour)
                continue
            sig.update(symbol=sym, rng=rng, c15_open=o15, ltp=px, vol24h=rng.get("vol24h"), b15=b15)
            if alerting:
                self.alert(book, side, sym, sig["stop_ref"], 0.0, None, now, rank[side], rng["to"], px,
                           f"{'BREAKOUT' if side == 'long' else 'BREAKDOWN'} 1H range {rng['low']:g}-{rng['high']:g} "
                           f"({rng['pct'] * 100:.2f}%); 15m open {o15:g}, LTP {px:g}")
            if busy:
                self.candidate_bo(sym, side, rng, now, cand, busy, colour=colour)
                continue
            self.ev("NSE4_SIGNAL", book, side, symbol=sym, rank=rank[side], rank_by="highest 24h volume",
                    body_low=rng["low"], body_high=rng["high"], wick_low=rng["wick_low"], wick_high=rng["wick_high"],
                    range_pct=round(rng["pct"] * 100, 3), candle_open=o15, ltp=px, stop_ref=sig["stop_ref"])
            why = self.enter_bo(sig, now, cand)
            self.candidate_bo(sym, side, rng, now, cand, why, colour=colour)

    def busy(self, book, sym):
        """(reason, short) when this book can't take a new trade now, else None."""
        b, c = self.b, self.c
        if book in RETIRED:
            return f"{book} is retired (alerts only)", "book retired"
        if b.state.get("paused"):
            return R.LATE_PAUSED, "paused"
        bk = b.book(book)
        if daily_limit_hit(bk, c["daily_loss"]):
            d = bk.get("us_day") or {}
            return (f"daily loss limit: balance ${bk['balance']:.2f} is {c['daily_loss'] * 100:g}% below "
                    f"${d.get('start', 0):.2f} at the day's start (09:30 New York)", "daily loss limit")
        n = len(b.book_trades(book))
        if n >= c["max_open"]:
            return f"{book} already has {n} trades open", "book busy"
        avail, why = R.avail_margin(b, book, c["min_trade_margin"])
        if why:
            return why[0], "book busy" if n else why[1]
        if any(t["symbol"] == sym for t in b.book_trades(book)):
            return f"this coin is already held by {book}", "already held"
        return None

    # ---- entries ----
    def enter_rsi(self, sig, now, cand):
        """2H RSI books. Returns None when entered, else (reason, short)."""
        c, b = self.c, self.b
        side, sym = sig["side"], sig["symbol"]
        book = book_of("rsi", side)
        busy = self.busy(book, sym)
        if busy:
            return self.skip(book, side, sym, busy)
        if side == "short":
            last = self.st["cooldown"].get(sym)
            if last and now - last < c["cooldown_short_min"] * 60:
                return self.skip(book, side, sym, (f"cooldown: the last {sym} short in {book} closed "
                                                   f"{(now - last) / 60:.0f} min ago (< {c['cooldown_short_min']:g} min)",
                                                   "cooldown"))
        try:
            px = b.all_prices(max_age=0).get(sym) or 0.0
        except Exception as ex:  # noqa: BLE001
            return self.skip(book, side, sym, (f"price lookup failed: {str(ex)[:120]}", "no price"))
        cand["ltp"] = px or None
        if px <= 0:
            return self.skip(book, side, sym, ("no price", "no price"))
        ok = px < sig["div_open"] if side == "short" else px > sig["div_open"]
        cand["entry_check"] = (f"{px:g} {'<' if ok else '>='} open {sig['div_open']:g}" if side == "short" else
                               f"{px:g} {'>' if ok else '<='} open {sig['div_open']:g}")
        if not ok:
            what = "below the red candle's body high" if side == "short" else "above the green candle's body low"
            return self.skip(book, side, sym, (f"entry check: price {px:g} not {what} {sig['div_open']:g}",
                                               "entry check"))
        setup = f"2H RSI {sig['rsi2h']:.1f} (2h candle {hm(sig['arm_candle'])}) | {sig['detail']}"
        return self.enter(book, side, sym, sig["stop_ref"], c["rsi_min_stop_pct"], True, setup, now, cand,
                          extra={"rsi_2h": sig["rsi2h"], "rsi_ref": sig["rsi_ref"], "rsi_div": sig["rsi_div"],
                                 "rsi_gap": sig["rsi_gap"], "div_candle": sig["div_time"], "ref_candle": sig["ref_time"],
                                 "div_open": sig["div_open"], "entry_check": cand["entry_check"]},
                          rsi=sig["rsi2h"], setup_time=sig["div_time"])

    def enter_bo(self, sig, now, cand):
        """1H BREAKOUT / BREAKDOWN. Returns None when entered, else (reason, short)."""
        side, sym, rng = sig["side"], sig["symbol"], sig["rng"]
        book = book_of("bo", side)
        word = "BREAKOUT" if side == "long" else "BREAKDOWN"
        setup = (f"{word} 1H range {rng['low']:g}-{rng['high']:g} ({rng['pct'] * 100:.2f}%, bodies; wicks "
                 f"{rng['wick_low']:g}-{rng['wick_high']:g}; candles {hm(rng['from'])}-{hm(rng['to'] + P1H)}) | 15m "
                 f"{hm(sig['b15'])} open {sig['c15_open']:g}, LTP {sig['ltp']:g} at minute {self.c['check_minute']:g} "
                 f"({'green' if side == 'long' else 'red'} so far) | rank {cand['rank']} (highest 24h volume first)")
        return self.enter(book, side, sym, sig["stop_ref"], 0.0, None, setup, now, cand,
                          extra={"range_low": rng["low"], "range_high": rng["high"], "wick_low": rng["wick_low"],
                                 "wick_high": rng["wick_high"], "range_pct": round(rng["pct"] * 100, 3),
                                 "candle_open": sig["c15_open"]},
                          rsi=None, setup_time=rng["to"] + P1H)

    def trend_day(self, sym, side, now, px):
        """(trail, gap, day_open, day_high, day_low): the day's open (09:30 New York) vs its high / low so far."""
        ds = us_day_start(now)
        n = int((now - ds) // P5M) + 2
        cs = [x for x in self.b.data.candles(sym, "5m", min(n, 1499), now) if x["time"] >= ds]
        if not cs or cs[0]["time"] != ds:
            return None
        hi, lo = max(max(x["high"] for x in cs), px), min(min(x["low"] for x in cs), px)
        ok, gap = open_at_extreme(side, cs[0]["open"], hi, lo, self.c["open_tol"])
        return ok, gap, cs[0]["open"], hi, lo

    def enter(self, book, side, sym, stop_ref, min_stop, trail, setup, now, cand, extra, rsi, setup_time):
        """Shared entry: price, stop, trend-day check (trail None = 1H books), size, capped IOC entry, trade."""
        c, b = self.c, self.b
        p = self.prods().get(sym)
        if p is None:
            return self.skip(book, side, sym, ("not in the universe any more", "not in universe"))
        try:
            ob = b.data.orderbook(sym, c["book_depth"])
        except Exception as ex:  # noqa: BLE001
            return self.skip(book, side, sym, (f"order book lookup failed: {str(ex)[:120]}", "no order book"))
        lv = ob[1] if side == "long" else ob[0]
        if not lv:
            return self.skip(book, side, sym, ("empty order book", "no order book"))
        tick, lev, ref = p["tick"], c["leverage"], lv[0][0]
        stop, cstop, basis = stop_for(side, stop_ref, ref, tick, min_stop, c["max_stop_pct"])
        cand.update(stop_candle=cstop, stop_used=stop, stop_pct=abs(ref - stop) / ref * 100, stop_basis=basis)
        if (stop >= ref) if side == "long" else (stop <= ref):
            return self.skip(book, side, sym, (f"price {ref:g} already past the stop level {stop:g}", "price past stop"))
        gap = None
        if trail is None:                               # 1H books: trend-day check at entry
            try:
                td = self.trend_day(sym, side, now, cand.get("ltp") or ref)
            except Exception as ex:  # noqa: BLE001
                td = None
                log.warning("NSE4 trend-day check %s: %s", sym, ex)
            if td is None:
                trail = False
                setup += " | trend-day check: no candles since the US open -> 2R target"
                cand["trend_day"] = "unknown"
            else:
                trail, gap, d_open, d_hi, d_lo = td
                cand.update(trend_day="yes" if trail else "no", open_gap_pct=round(gap * 100, 4), day_open=d_open)
                what = "≈ high" if side == "short" else "≈ low"
                setup += (f" | day open {d_open:g} (09:30 New York) {what} ({gap * 100:.2f}%) → trailing, no target"
                          if trail else f" | day open {d_open:g} vs day {'high' if side == 'short' else 'low'} "
                                        f"{d_hi if side == 'short' else d_lo:g}: {gap * 100:.2f}% → {c['rr']:g}R target")
        else:
            setup += " | trailing, no target"
        liq = R.liq_price(side, ref, lev, c["mmr"])
        liq_pct = abs(liq - ref) / ref
        if liq_pct <= abs(ref - stop) / ref + b.cfg.get("entry_slip_cap_pct", 0.001):
            return self.skip(book, side, sym, (f"liquidation {liq:g} ({liq_pct * 100:.2f}%) is not beyond the stop "
                                               f"{stop:g} at {lev:g}x", "liquidation before stop"))
        avail, why = R.avail_margin(b, book, c["min_trade_margin"])
        if why:
            return self.skip(book, side, sym, why)
        equity = b.book(book)["balance"]
        impact = R.impact_limit(lv, p["cv"], c["max_impact"])
        n, info = R.size_for(avail, lev, ref, p["cv"], p["min_notional"], impact)
        cand.update(free_margin=round(avail, 4), target_qty=info.get("target_qty"), impact_qty=info.get("impact_qty"))
        if n < 1:
            return self.skip(book, side, sym, (f"size: {info.get('skip')}", info.get("short", "size (min notional)")))
        need = c["min_trade_margin"] * equity
        if info["margin"] < need:
            return self.skip(book, side, sym, (f"too small: margin ${info['margin']:.2f} ({info['binding']} binds) < "
                                               f"{c['min_trade_margin'] * 100:g}% of the book's balance ${equity:.2f}",
                                               "too small"))
        cand["size"] = n * p["cv"]
        tx = {"side": side, "symbol": sym, "product_id": p["id"], "contracts": n, "cv": p["cv"], "tick": tick}
        why = b.capped_entry(tx, p["min_notional"], ob, impact_qty=impact,
                             impact_capped=info["binding"] == "price impact", sweep=R.walk_price(lv, n * p["cv"]))
        cand["exec"] = tx.get("exec")
        if why:
            return self.skip(book, side, sym, (f"{why} (capped IOC entry)", why))
        n, entry = tx["contracts"], tx["entry"]
        qty = n * p["cv"]
        cand["size"] = qty
        stop, cstop, basis = stop_for(side, stop_ref, entry, tick, min_stop, c["max_stop_pct"])
        if (stop >= entry) if side == "long" else (stop <= entry):
            return self.skip(book, side, sym, (f"average fill {entry:g} already past the stop level {stop:g}",
                                               "fill past stop"))
        r = abs(entry - stop)
        tp = None if trail else target_for(side, entry, r, tick, c["rr"])
        liq = R.round_tick(R.liq_price(side, entry, lev, c["mmr"]), tick, "nearest")
        loss_usd, loss_pct = R.loss_if_stopped(side, qty, entry, stop, b.cfg["fee_pct_per_side"], equity)
        cand.update(stop_candle=cstop, stop_used=stop, stop_pct=r / entry * 100, stop_basis=basis, hard_stop=stop,
                    liq_price=liq, loss_pct_if_stopped=round(loss_pct, 2), r_pct=round(r / entry * 100, 3),
                    target=tp)
        info.update(notional=qty * entry, risk_usd=qty * r, margin=qty * entry / lev)
        us = us_hours(now)
        xe = tx["exec"]
        stop_txt = (f"stop {stop:g} ({r / entry * 100:.2f}%, 1 tick beyond the "
                    f"{'divergence candle' if book in (RSI_SHORT, RSI_LONG) else 'range wicks'} {cstop:g})"
                    if basis == "candle" else
                    f"stop {stop:g}: the candle stop {cstop:g} ({abs(entry - cstop) / entry * 100:.2f}%) widened to "
                    f"{min_stop * 100:g}%" if basis.startswith("min") else
                    f"stop {stop:g}: the {'candle' if book in (RSI_SHORT, RSI_LONG) else 'range'} stop {cstop:g} "
                    f"({abs(entry - cstop) / entry * 100:.2f}%) capped at {c['max_stop_pct'] * 100:g}%")
        detail = (f"{setup} | {stop_txt} | "
                  + (f"target {tp:g} ({c['rr']:g}R), BE {c['be_r']:g}R" if tp else
                     f"no target: BE {c['be_r']:g}R, trail from {c['trail_start_r']:g}R")
                  + f" | US hours: {'yes' if us else 'no'}"
                  f" | fill {qty:g}/{xe['qty_intended']:g} @ {entry:g} (ref {xe['entry_ref']:g}, cap {xe['entry_cap']:g}, "
                  f"{xe['entry_children']} IOC, slippage {xe['entry_slip_pct']:+.3f}% = ${xe['entry_slip_usd']:.4f}"
                  + (", price-impact limit" if xe["liq_capped"] == "yes" else "") + ")"
                  f" | size: target {info['target_qty']:g} (free ${avail:.2f} x {lev:g}), impact limit "
                  f"{info['impact_qty']:g} | liq {liq:g}, loss if stopped ${loss_usd:.2f} = {loss_pct:.1f}% of the book")
        ex = dict(extra, detail=detail, r=r, last_price=cand.get("ltp") or entry, us_hours=us, us_day=us_day_key(now),
                  stop_basis=basis, candle_stop=cstop, trend_day=cand.get("trend_day"),
                  open_gap_pct=cand.get("open_gap_pct"), day_open=cand.get("day_open"),
                  target_qty=info["target_qty"], impact_qty=info["impact_qty"], size_binding=info["binding"],
                  free_margin=round(avail, 4), equity=round(equity, 4))
        t = {"mode": b.cfg["mode"], "book": book, "side": side, "symbol": sym, "product_id": p["id"],
             "contracts": n, "cv": p["cv"], "tick": tick, "entry": entry, "stop": stop, "tp": tp,
             "signal_close": cand.get("ltp") or entry, "rsi": rsi, "strategy": STRATEGY, "strategy_name": book,
             "extra": ex, "ob": None, "setup_time": setup_time, "opened_ts": int(now), "last_checked": int(now),
             "equity": equity, "protected": None, "stop_source": basis, "exec": xe,
             "leverage": lev, "margin": info["margin"], "hard_stop": stop, "liq_price": liq,
             "loss_if_stopped_usd": round(loss_usd, 4), "loss_if_stopped_pct": round(loss_pct, 2),
             # exits (bot.check_exit_by_candles): BE at 1R; trail from 3R (trail trades) or the 2R target
             "trail": bool(trail), "trail_r": 0, "stop_set": True, "touch_close": 0, "tc_low": entry, "tc_high": entry,
             "be_r": c["be_r"], "trail_start_r": c["trail_start_r"], "best_r": 0.0}
        R.record_leftover(b.book(book), xe["liq_capped"], avail, info["margin"], sym, now)
        b.finish_entry(t, info, now)
        t["risk0"] = t["r_entry"] = r                      # 1R = entry -> stop at entry, never changed
        b.save_state()
        self.ev("NSE4_ENTRY", book, side, symbol=sym, entry=entry, stop=stop, stop_basis=basis, target=tp,
                trail=bool(trail), trend_day=cand.get("trend_day"), us_hours=us, margin_usd=round(info["margin"], 2))
        return None

    def skip(self, book, side, sym, why):
        self.ev("NSE4_SKIP", book, side, symbol=sym, reason=why[0])
        return why

    # ---- candidates.csv ----
    def row(self, now, book, sym, side, check, cand, why):
        row = {"time": datetime.fromtimestamp(now, IST).strftime("%Y-%m-%d %H:%M:%S"), "bot": "binance-bot",
               "book": book, "strategy": book, "symbol": sym, "side": side.upper(), "check": check,
               "taken": "no" if why else "yes", "reason": why[1] if why else "", "rank": cand.get("rank"),
               "ltp": cand.get("ltp"), "us_hours": "yes" if us_hours(now) else "no"}
        row.update({k: cand.get(k) for k in ("stop_candle", "stop_used", "size", "free_margin", "target_qty",
                                             "impact_qty", "hard_stop", "liq_price", "loss_pct_if_stopped", "r_pct",
                                             "target", "entry_check", "candle_open", "trend_day", "open_gap_pct",
                                             "stop_basis", "day_open")})
        for k in ("stop_candle", "stop_used", "hard_stop", "liq_price", "target", "day_open"):
            if isinstance(row.get(k), float):
                row[k] = round(row[k], 10)
        if cand.get("stop_pct") is not None:
            row["stop_pct"] = round(cand["stop_pct"], 3)
        xe = cand.get("exec") or {}
        row.update({k: xe.get(k) for k in ("depth5_qty", "liq_cap_qty", "liq_capped", "entry_ref", "entry_cap",
                                           "entry_avg", "entry_slip_pct", "entry_children", "qty_intended",
                                           "qty_filled")})
        row["entry_slip_money"] = xe.get("entry_slip_usd")
        return row

    def write(self, row):
        try:
            path = os.path.join(self.b.cfg["data_dir"], "candidates.csv")
            new = not os.path.exists(path)
            with open(path, "a", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=R.CAND_COLS, extrasaction="ignore")
                if new:
                    w.writeheader()
                w.writerow({k: ("" if v is None else v) for k, v in row.items()})
        except Exception as ex:  # noqa: BLE001
            log.warning("candidates.csv (NSE4): %s", ex)

    def candidate_rsi(self, sig, book, check, now, cand, why):
        row = self.row(now, book, sig["symbol"], sig["side"], check, cand, why)
        row.update(arm_rsi=sig["rsi2h"], ref_time=ist(sig["ref_time"]), ref_price=sig["ref_price"],
                   ref_rsi=sig["rsi_ref"], div_time=ist(sig["div_time"]), div_price=sig["div_price"],
                   div_rsi=sig["rsi_div"], rsi_gap=sig["rsi_gap"], div_open=sig["div_open"], level=sig["div_open"],
                   vol24h_usdt=round(sig["vol24h"]) if sig.get("vol24h") else None, rank_by="2h RSI")
        self.write(row)

    def candidate_bo(self, sym, side, rng, now, cand, why, colour=None):
        px = cand.get("ltp")
        row = self.row(now, book_of("bo", side), sym, side, "15m min 12", cand, why)
        row.update(range_low=rng["low"], range_high=rng["high"], candle_colour=colour,
                   beyond_pct=round(beyond(side, rng, px) * 100, 4) if px else None,
                   level=rng["high"] if side == "long" else rng["low"], range_pct=round(rng["pct"] * 100, 3),
                   ref_time=ist(rng["from"]), vol24h_usdt=round(rng["vol24h"]) if rng.get("vol24h") else None,
                   rank_by="volume")
        self.write(row)

    # ---- reporting ----
    def status_lines(self):
        arms = self.st["arms"]
        s = sorted(((k, a) for k, a in arms.items() if a["side"] == "short"), key=lambda kv: -kv[1]["rsi"])
        lo = sorted(((k, a) for k, a in arms.items() if a["side"] == "long"), key=lambda kv: kv[1]["rsi"])
        u = self.st.get("universe") or {}
        lines = [f"NSE4: universe {len(u.get('symbols') or [])} ({u.get('day', '-')}) | 2H RSI armed short {len(s)} / "
                 f"long {len(lo)} | 1H ranges {len(self.st['ranges'])}"
                 + (f" | last 1h check {hm(self.st['last_hour'])}" if self.st["last_hour"] else "")]
        lines += [f"  short {k} 2h RSI {a['rsi']}" for k, a in s[:4]]
        lines += [f"  long {k} 2h RSI {a['rsi']}" for k, a in lo[:4]]
        for name in BOOKS:
            bk = self.b.state["books"].get(name) or {}
            d = bk.get("us_day") or {}
            if daily_limit_hit(bk, self.c["daily_loss"]) if bk else False:
                lines.append(f"  {name}: daily loss limit hit (day start ${d.get('start', 0):.2f})")
        return lines

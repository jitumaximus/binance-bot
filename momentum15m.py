"""
MOMENTUM 15M LONG / MOMENTUM 15M SHORT (30 Dec 2026): two $1,000 PAPER books, 5x isolated, fed by one shared signal.
PAPER ONLY: no order is ever sent (refuses live, like funding_flush.py / breadth4h.py); started by bot.py when
MOM15_ENABLED=1 (default) in paper mode on EXCHANGE=binance.

They replace MOMENTUM 15M (19-30 Dec 2026, one long/short book, 60-min exit), retired as "MOMENTUM 15M v1 (60-min
exit)" by tools/mom15_split.py (its code: momentum15m_v1.py; its logs: data/mom15/*.csv; its state: "mom15_v1").

Universe: on the 1st of each month 00:00 UTC (and at the first start, for the current month) the top 100 TRADING USDT
perpetuals by average daily QUOTE volume (USDT, 1d klines field 7) over the 30 full UTC days before the 1st,
stablecoins / pegged tokens, BTCDOM and gold / silver tokens out (wild.py's exclusions). Saved in state with each
coin's 30-day average.

Signal (both books), at every 5m close, ~3 s after it: one 5m klines call per universe coin (limit 6, in parallel).
  r15 = close of the 5m candle just closed / close of the candle 3 before it - 1
  market = median r15 of the universe coins priced; rel = r15 - market.
  rel >= +10% -> LONG -> MOMENTUM 15M LONG; rel <= -10% -> SHORT -> MOMENTUM 15M SHORT.
  Skipped: coin already open in that book, no free slot in that book (max 4), fewer than 50 coins priced, the check
  more than 60 s late. No cooldown: a coin can be taken again as soon as its trade has closed. Several signals on
  one close: the highest 30-day average volume first.
Entry: at market at once (the next 5m candle's open, ~3 s in): the order walks the live depth (50 levels), that
  average is the fill. Size: margin 5% of the book's balance (never more than its free margin) x 5x = notional 25%,
  capped by the existing order-book rule: the quantity whose average fill stays within 0.05% of the best price
  (rsi1h.impact_limit).
Exits, on the last price every 3 s:
  1. initial stop: long = lowest low of the last 3 closed 5m candles (short: highest high), at least 0.3% and at
     most 5% from the entry.
  2. breakeven: once the best price since entry is 8% in our favour, the stop moves to entry +0.2% (short -0.2%),
     once, never loosened.
  3. trail: best price x 0.85 (short x 1.15); the active stop is the tighter of the stop and the trail.
  4. time: 72 h after the entry, at market.
  5. liquidation: the 5x isolated liquidation price (maintenance 0.5%); the whole margin is lost.
  A stop / breakeven / trail exit fills at the worse of its level and the current price, walked through the live
  depth (never better than the level). A loss is never more than the trade's margin.
  Exit reasons: STOP, BREAKEVEN, TRAIL, TIME, LIQUIDATED, MANUAL (and "MANUAL CLOSE (reset)" at a reset).
Funding: the real rate (/fapi/v1/fundingRate) at every settlement the trade is open through (each coin's own
  interval), paid or received, in the balance at once; funding_usd per trade, in its net P&L.
Costs: taker 0.05% + 18% GST per fill; the slippage is the real book's.
Logs: data/mom15/v2/candidates.csv (every signal, taken or not, why), data/mom15/v2/checks.csv (one line per 5m
  check), data/mom15/v2/long/trades.csv + short/trades.csv (one per book); trades.csv (strategy = the book, the
  existing slippage columns); events.jsonl MOM_ENTRY / MOM_BE / MOM_EXIT. State: state.json "mom15".
Telegram, tagged [MOM LONG] / [MOM SHORT]: entry, "stop moved to breakeven", exit; Monday 09:00 IST the week per book;
  /mm (status), /mmclose SYMBOL | all [long | short].
"""
import csv
import logging
import math
import os
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import execution as X
import rsi1h as R
import wild

log = logging.getLogger("bot")
IST = ZoneInfo("Asia/Kolkata")
BOOK_LONG, BOOK_SHORT = "MOMENTUM 15M LONG", "MOMENTUM 15M SHORT"
BOOKS = (BOOK_LONG, BOOK_SHORT)
SIDE_BOOK = {"LONG": BOOK_LONG, "SHORT": BOOK_SHORT}
TAG = {BOOK_LONG: "[MOM LONG]", BOOK_SHORT: "[MOM SHORT]"}
SUB = {BOOK_LONG: "long", BOOK_SHORT: "short"}
OTHER = {BOOK_LONG: BOOK_SHORT, BOOK_SHORT: BOOK_LONG}
NY = ZoneInfo("America/New_York")                       # the bot's day summary follows the New York date
HELD = "held by other momentum book"                     # 31 Dec 2026: one coin, one momentum book at a time
BOTH = "signals for both books on the same candle"
V1_BOOK = "MOMENTUM 15M v1 (60-min exit)"
M5 = 300
DAY = 86400
CAND_COLS = ["time_ist", "candle_close_ist", "book", "symbol", "side", "close", "r15_pct", "market_pct", "rel_pct",
             "qvol_30d", "stop_candles", "stop", "stop_pct", "stop_basis", "taken", "reason", "best_price",
             "entry_avg", "entry_vs_signal_pct", "entry_impact_pct", "qty_target", "qty_impact", "qty_filled"]
TRADE_COLS = ["book", "symbol", "side", "signal_close_ist", "signal_price", "rel_pct", "r15_pct", "market_pct",
              "qvol_30d", "entry_time_ist", "entry", "entry_touch", "entry_vs_signal_pct", "entry_impact_pct",
              "qty_target", "qty", "notional", "margin", "init_stop", "init_stop_pct", "stop_basis", "liq_price",
              "be_armed_ist", "best_price", "best_pct", "final_stop", "trail_at_exit", "exit_time_ist", "exit",
              "exit_reason", "exit_ref", "exit_touch", "exit_vs_ref_pct", "exit_impact_pct", "book_held_all",
              "hold_h", "fees", "funding_usd", "funding_settlements", "gross_pnl", "net_pnl", "net_pct_margin",
              "net_pct_balance", "slip_usd", "balance_after"]
CHECK_COLS = ["check_time_ist", "candle_close_ist", "late_s", "priced", "market_pct", "signals", "taken", "note"]
STOP_KINDS = ("STOP", "BREAKEVEN", "TRAIL")


def load_cfg(env=None):
    e = os.environ if env is None else env

    def f(k, d):
        try:
            return float(e.get(k, d))
        except (TypeError, ValueError):
            return float(d)
    return dict(
        enabled=str(e.get("MOM15_ENABLED", "1")).strip().lower() in ("1", "true", "yes", "on"),
        start_balance=f("MOM15_START_BALANCE", 1000), top_n=int(f("MOM15_TOP_N", 100)),
        uni_days=int(f("MOM15_UNI_DAYS", 30)), rel_th=f("MOM15_REL_TH", 0.10), bars=int(f("MOM15_BARS", 3)),
        min_priced=int(f("MOM15_MIN_PRICED", 50)), delay_s=f("MOM15_DELAY_S", 3), late_s=f("MOM15_LATE_S", 60),
        margin_frac=f("MOM15_MARGIN_FRAC", 0.05), leverage=f("MOM15_LEVERAGE", 5), max_open=int(f("MOM15_MAX_OPEN", 4)),
        hold_s=int(f("MOM15_HOLD_H", 72) * 3600), stop_cap=f("MOM15_STOP_CAP", 0.05),
        stop_floor=f("MOM15_STOP_FLOOR", 0.003), be_at=f("MOM15_BE_AT", 0.08), be_lock=f("MOM15_BE_LOCK", 0.002),
        trail=f("MOM15_TRAIL", 0.15), mmr=f("MOM15_MMR", 0.005), max_impact=f("MOM15_MAX_IMPACT", 0.0005),
        depth=int(f("MOM15_DEPTH", 50)), taker_fee=f("MOM15_TAKER_FEE", 0.0005) * 1.18,
        price_every_s=min(f("MOM15_PRICE_EVERY_S", 3), 15), workers=int(f("MOM15_WORKERS", 8)))


# ---------------- pure rules (unit-tested) ----------------
def month_start(ts):
    d = datetime.fromtimestamp(ts, timezone.utc)
    return int(datetime(d.year, d.month, 1, tzinfo=timezone.utc).timestamp())


def avg_volumes(days, m_start, n_days=30):
    """days: {symbol: {day open (s): quote volume}} -> {symbol: average daily quote volume over the n_days full UTC
    days before m_start} (over the days a coin has in that window)"""
    lo = m_start - n_days * DAY
    out = {}
    for s, d in days.items():
        v = [q for t, q in d.items() if lo <= int(t) < m_start]
        if v:
            out[s] = sum(v) / len(v)
    return out


def top_by_volume(days, m_start, top=100, n_days=30):
    avg = avg_volumes(days, m_start, n_days)
    return [s for s, _ in sorted(avg.items(), key=lambda x: (-x[1], x[0]))[:top]]


def parse_klines(raw):
    return [{"t": int(k[0]) // 1000, "o": float(k[1]), "h": float(k[2]), "l": float(k[3]), "c": float(k[4])}
            for k in raw or []]


def bars_for(cs, close, n=3):
    """the 5m candles needed at a close: the n+1 closed candles ending at `close` (oldest first), or None"""
    by = {k["t"]: k for k in cs}
    out = [by.get(close - M5 * (n + 1 - i)) for i in range(n + 1)]
    return out if all(out) else None


def r15(bars):
    """bars: n+1 candles, oldest first -> close of the last / close of the first - 1"""
    return bars[-1]["c"] / bars[0]["c"] - 1 if bars[0]["c"] > 0 else None


def find_signals(r15s, th=0.10):
    """r15s: {symbol: r15} -> (market median, [(symbol, side, r15, rel)])"""
    if not r15s:
        return None, []
    mkt = statistics.median(r15s.values())
    out = []
    for s, r in r15s.items():
        rel = r - mkt
        if rel >= th - 1e-12:
            out.append((s, "LONG", r, rel))
        elif rel <= -th + 1e-12:
            out.append((s, "SHORT", r, rel))
    return mkt, out


def candle_stop(side, bars):
    """the last 3 closed candles' lowest low (long) / highest high (short): the signal candle + the 2 before"""
    last3 = bars[-3:]
    return min(b["l"] for b in last3) if side == "LONG" else max(b["h"] for b in last3)


def stop_for(side, entry, cstop, cap=0.05, floor=0.003, tick=0.0):
    """(stop, stop %, basis): the candle stop, at most `cap` and at least `floor` from the entry (rounded to the tick
    away from the entry)"""
    sgn = 1 if side == "LONG" else -1
    dist = (entry - cstop) * sgn / entry if entry else 0.0
    if dist > cap:
        stop, basis = entry * (1 - sgn * cap), f"capped at {cap * 100:g}%"
    elif dist < floor:
        stop, basis = entry * (1 - sgn * floor), f"floored at {floor * 100:g}%"
    else:
        stop, basis = cstop, "3 candles"
    if tick:
        stop = X.round_tick(stop, tick, "down" if side == "LONG" else "up")
    return stop, abs(entry - stop) / entry * 100 if entry else None, basis


def stop_hit(side, px, stop):
    return px <= stop if side == "LONG" else px >= stop


def tighter(side, a, b):
    """the tighter (closer to the price, more protective) of two stops"""
    return max(a, b) if side == "LONG" else min(a, b)


def worse(side, a, b):
    """the worse exit price for us: a long sells (lower is worse), a short buys back (higher is worse)"""
    return min(a, b) if side == "LONG" else max(a, b)


def fav(side, entry, px):
    """move in our favour, a fraction"""
    return (px / entry - 1) * (1 if side == "LONG" else -1) if entry else 0.0


def be_level(side, entry, lock=0.002):
    return entry * (1 + lock) if side == "LONG" else entry * (1 - lock)


def trail_level(side, best, trail=0.15):
    return best * (1 - trail) if side == "LONG" else best * (1 + trail)


def update_stops(p, px, c, now=None):
    """one price: best price since entry, the one-time breakeven move, the trail. Returns True when breakeven was just
    armed. p: side, entry, stop, best, be_at, trail (updated in place); p['active'] = the tighter of stop and trail,
    p['active_kind'] = STOP / BREAKEVEN / TRAIL."""
    side = p["side"]
    p["best"] = max(p["best"], px) if side == "LONG" else min(p["best"], px)
    armed = False
    if not p.get("be_at") and fav(side, p["entry"], p["best"]) >= c["be_at"] - 1e-12:
        p["be_at"] = now or time.time()
        p["stop"] = tighter(side, p["stop"], be_level(side, p["entry"], c["be_lock"]))
        armed = True
    p["trail"] = trail_level(side, p["best"], c["trail"])
    act = tighter(side, p["stop"], p["trail"])
    p["active"] = act
    if act == p["stop"]:
        p["active_kind"] = "BREAKEVEN" if p.get("be_at") else "STOP"
    else:
        p["active_kind"] = "TRAIL"
    return armed


def liq_hit(side, px, liq):
    return bool(liq) and (px <= liq if side == "LONG" else px >= liq)


def signed_slip(side, ref, px, opening):
    """% worse than ref (positive = worse for us): a long's entry / a short's exit buys"""
    if not ref or not px:
        return None
    buy = (side == "LONG") == opening
    return ((px - ref) if buy else (ref - px)) / ref * 100


def pnl(side, entry, exit_, qty, fee, margin, funding=0.0):
    """(gross, fees, net): net = gross - fees - funding paid, never below -margin"""
    sgn = 1 if side == "LONG" else -1
    gross = (exit_ - entry) * qty * sgn
    fees = (entry + exit_) * qty * fee
    return gross, fees, max(gross - fees - funding, -margin)


def funding_paid(side, qty, mark, rate):
    """+ = paid: longs pay a positive rate, shorts a negative one"""
    return rate * qty * mark * (1 if side == "LONG" else -1)


def market_fill(levels, qty):
    """walk the levels for qty: (average, all filled?). What the fetched depth can't hold fills at its last level."""
    got, avg = X.walk_market(levels, qty)
    if not levels:
        return None, False
    if got >= qty - 1e-12:
        return avg, True
    rest = qty - got
    last = levels[-1][0]
    return ((avg or last) * got + last * rest) / qty, False


def week_start(ts):
    """the Monday 09:00 IST at or before ts"""
    d = datetime.fromtimestamp(ts, IST)
    m = (d - timedelta(days=d.weekday())).replace(hour=9, minute=0, second=0, microsecond=0)
    if m > d:
        m -= timedelta(days=7)
    return m


def book_stats(rows, start):
    """rows of a book's trades.csv -> trades, wins, win %, average net % of margin, max drawdown %, funding $"""
    n = len(rows)
    wins = sum(1 for r in rows if float(r["net_pnl"]) > 0)
    peak, dd = start, 0.0
    for r in rows:
        bal = float(r["balance_after"])
        peak = max(peak, bal)
        dd = min(dd, (bal / peak - 1) * 100 if peak else 0.0)
    return {"trades": n, "wins": wins, "win_pct": wins / n * 100 if n else None,
            "avg_net_pct": sum(float(r["net_pct_margin"]) for r in rows) / n if n else None,
            "max_dd_pct": dd, "funding": sum(float(r["funding_usd"] or 0) for r in rows),
            "net": sum(float(r["net_pnl"]) for r in rows)}


def ist(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%Y-%m-%d %H:%M:%S")


def hm(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%H:%M")


def dhm(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%d %b %H:%M")


def f8(x):
    return "" if x is None else f"{x:.8g}"


def f4(x):
    return "" if x is None else f"{x:.4f}"


# ---------------- the books ----------------
class Momentum:
    def __init__(self, bot, cfg=None):
        self.b = bot
        self.c = cfg or load_cfg()
        self.dir = os.path.join(bot.cfg["data_dir"], "data", "mom15", "v2")
        for b in BOOKS:
            os.makedirs(os.path.join(self.dir, SUB[b]), exist_ok=True)
        self._t = {"px": 0, "info": 0}
        self.prod = {}
        self.sleep = time.sleep
        st = bot.state.get("mom15")
        if not isinstance(st, dict) or st.get("version") != 2:
            if isinstance(st, dict) and st:                   # the v1 state, not migrated (tools/mom15_split.py)
                bot.state.setdefault("mom15_v1", st)
            st = bot.state["mom15"] = {"version": 2}
        st.setdefault("pos", [])                 # every open trade of both books, each with its "book"
        st.setdefault("universe", None)
        st.setdefault("done", 0)                 # the last 5m close checked
        st.setdefault("last_check", None)
        st.setdefault("totals", {})
        for b in BOOKS:
            st["totals"].setdefault(b, {"fees": 0.0, "funding": 0.0})
        st.setdefault("week_sent", None)

    @property
    def st(self):
        return self.b.state["mom15"]

    def book(self, name):
        if name not in (self.b.state.get("books") or {}):
            self.ensure_books()
        return self.b.state["books"][name]

    def pos_of(self, name):
        return [p for p in self.st["pos"] if p["book"] == name]

    def ensure_books(self):
        if self.b.state.get("books") is None:
            self.b.state["books"] = {}
        new = False
        for name in BOOKS:
            if name not in self.b.state["books"]:
                nb = self.b.new_book(round(self.c["start_balance"], 4))
                nb["since"] = datetime.now(IST).isoformat(timespec="seconds")
                nb["kind"] = "mom15"
                self.b.state["books"][name] = nb
                new = True
        if new:
            self.b.save_state()

    def startup_line(self):
        u = self.st.get("universe") or {}
        bal = ", ".join(f"{n.split()[-1]} ${self.book(n)['balance']:.2f} ({len(self.pos_of(n))} open)" for n in BOOKS)
        c = self.c
        return (f"\nMOMENTUM 15M LONG / SHORT [PAPER]: {bal} | top {c['top_n']} perps "
                f"({u.get('month', 'universe at the first check')}), every 5m close: 15-min move vs the market median "
                f">= +{c['rel_th'] * 100:g}% -> LONG book, <= -{c['rel_th'] * 100:g}% -> SHORT book | at market | stop "
                f"3 candles ({c['stop_floor'] * 100:g}-{c['stop_cap'] * 100:g}%), breakeven at +{c['be_at'] * 100:g}%, "
                f"trail {c['trail'] * 100:g}%, out after {c['hold_s'] // 3600} h | margin {c['margin_frac'] * 100:g}% x "
                f"{c['leverage']:g}x, max {c['max_open']} per book")

    def status_lines(self):
        now = time.time()
        out = []
        for name in BOOKS:
            bk = self.book(name)
            out.append(f"{name}: ${bk['balance']:.2f} (start ${bk['start']:.0f}), {bk['trades']} trades, "
                       f"{bk['wins']} won, {len(self.pos_of(name))}/{self.c['max_open']} open")
            for p in self.pos_of(name):
                out.append(f"  {p['side']} {p['symbol']} @ {p['entry']:.6g} | stop {p['stop']:.6g}"
                           f"{' (breakeven)' if p.get('be_at') else ''}, trail {p.get('trail') or 0:.6g} | "
                           f"best {fav(p['side'], p['entry'], p['best']) * 100:+.1f}% | time left "
                           f"{max(0, int(p['exit_by'] - now)) // 3600} h")
        lc = self.st.get("last_check") or {}
        if lc:
            out.append(f"  last check {lc.get('candle', '')} IST: {lc.get('note', '')}")
        return out

    # ---- market data ----
    def req(self, path, params=None):
        return self.b.data.request("GET", path, params=params)

    def load_info(self):
        """TRADING USDT perpetuals, crypto only (wild.py's exclusions) -> {symbol: tick, step, min_notional}"""
        d = self.req("/fapi/v1/exchangeInfo")
        out = {}
        for s in (d or {}).get("symbols", []):
            if s.get("contractType") != "PERPETUAL" or s.get("quoteAsset") != "USDT" or s.get("status") != "TRADING":
                continue
            sym, base = s["symbol"], s.get("baseAsset", "")
            if sym in wild.EXCLUDE or wild.is_stable(sym, base) or wild.is_commodity(
                    sym, base, s.get("underlyingType", "COIN"), s.get("underlyingSubType") or ()):
                continue
            fl = {x.get("filterType"): x for x in s.get("filters") or []}
            try:
                out[sym] = {"tick": float(fl.get("PRICE_FILTER", {}).get("tickSize") or 0),
                            "step": float(fl.get("LOT_SIZE", {}).get("stepSize") or 0),
                            "min_notional": float(fl.get("MIN_NOTIONAL", {}).get("notional") or 5)}
            except (TypeError, ValueError):
                continue
        self.prod = out

    def build_universe(self, now):
        ms = month_start(now)
        syms = sorted(self.prod)

        def one(s):
            try:
                raw = self.req("/fapi/v1/klines", {"symbol": s, "interval": "1d", "startTime": (ms - 31 * DAY) * 1000,
                                                   "endTime": ms * 1000 - 1, "limit": 35})
                return s, {int(k[0]) // 1000: float(k[7]) for k in raw or []}
            except Exception as ex:  # noqa: BLE001
                log.warning("MOM15 1d klines %s: %s", s, ex)
                return s, {}
        with ThreadPoolExecutor(self.c["workers"]) as ex:
            days = dict(ex.map(one, syms))
        avg = avg_volumes(days, ms, self.c["uni_days"])
        top = [s for s, _ in sorted(avg.items(), key=lambda x: (-x[1], x[0]))[:self.c["top_n"]]]
        self.st["universe"] = {"month": datetime.fromtimestamp(ms, timezone.utc).strftime("%Y-%m"), "symbols": top,
                               "qvol30": {s: round(avg[s], 2) for s in top},
                               "built": datetime.fromtimestamp(now, IST).isoformat(timespec="seconds"),
                               "candidates": len(syms)}
        self.b.save_state()
        log.info("MOM15 universe %s: top %d of %d: %s", self.st["universe"]["month"], len(top), len(syms),
                 ", ".join(top))
        return top

    def qvol30(self, sym):
        return ((self.st.get("universe") or {}).get("qvol30") or {}).get(sym, 0.0)

    def klines(self, sym):
        raw = self.req("/fapi/v1/klines", {"symbol": sym, "interval": "5m", "limit": self.c["bars"] + 3})
        return parse_klines(raw)

    # ---- the loop ----
    def tick(self, now):
        try:
            if now - self._t["info"] >= 3600 or not self.prod:
                self._t["info"] = now
                self.load_info()
            u = self.st.get("universe") or {}
            if self.prod and (u.get("month") != datetime.fromtimestamp(month_start(now), timezone.utc)
                              .strftime("%Y-%m") or not u.get("qvol30")):
                self.build_universe(now)
        except Exception:  # noqa: BLE001
            log.exception("MOM15 universe failed")
        if self.st["pos"] and now - self._t["px"] >= self.c["price_every_s"]:
            self._t["px"] = now
            try:
                self.check_exits(now)
            except Exception:  # noqa: BLE001
                log.exception("MOM15 price check failed")
        close = int(now // M5) * M5
        if close > self.st["done"] and now >= close + self.c["delay_s"]:
            self.st["done"] = close
            try:
                self.check(now, close)
            except Exception:  # noqa: BLE001
                log.exception("MOM15 check failed")
            self.b.save_state()
        try:
            self.weekly(now)
        except Exception:  # noqa: BLE001
            log.exception("MOM15 weekly summary failed")
        try:
            self.daily(now)
        except Exception:  # noqa: BLE001
            log.exception("MOM15 day summary failed")

    def scan(self, close):
        """the signal at a close, nothing opened: (coins priced, market median, [(symbol, side, r15, rel, bars)],
        {symbol: rel} of every coin priced)"""
        syms = list((self.st.get("universe") or {}).get("symbols") or [])

        def one(s):
            try:
                return s, bars_for(self.klines(s), close, self.c["bars"])
            except Exception as ex:  # noqa: BLE001
                log.warning("MOM15 klines %s: %s", s, ex)
                return s, None
        with ThreadPoolExecutor(self.c["workers"]) as ex:
            got = dict(ex.map(one, syms))
        miss = [s for s, b in got.items() if b is None]
        if miss:                                              # the candle can be a moment late: one retry
            self.sleep(1.5)
            with ThreadPoolExecutor(self.c["workers"]) as ex:
                got.update({s: b for s, b in ex.map(one, miss) if b is not None})
        bars = {s: b for s, b in got.items() if b is not None}
        r = {s: x for s, b in bars.items() if (x := r15(b)) is not None}
        mkt, sigs = find_signals(r, self.c["rel_th"])
        rels = {s: x - mkt for s, x in r.items()} if mkt is not None else {}
        return len(r), mkt, [(s, side, x, rel, bars[s]) for s, side, x, rel in sigs], rels

    def check(self, now, close):
        late = now - close
        if not (self.st.get("universe") or {}).get("symbols"):
            return self.log_check(now, close, late, 0, None, 0, 0, "no universe yet")
        if late > self.c["late_s"]:
            return self.log_check(now, close, late, 0, None, 0, 0, f"{late:.0f} s late: skipped")
        priced, mkt, sigs, _ = self.scan(close)
        if priced < self.c["min_priced"]:
            return self.log_check(now, close, time.time() - close, priced, None, 0, 0,
                                  f"only {priced} coins priced: skipped")
        sigs.sort(key=lambda x: (-self.qvol30(x[0]), x[0]))
        sides = {}
        for s_, side_, *_ in sigs:
            sides.setdefault(s_, set()).add(side_)
        taken = 0
        for sym, side, r15v, rel, bs in sigs:
            cand = {"book": SIDE_BOOK[side], "symbol": sym, "side": side, "close": bs[-1]["c"], "r15": r15v,
                    "market": mkt, "rel": rel, "cstop": candle_stop(side, bs), "qvol": self.qvol30(sym),
                    "candle": close}
            if len(sides[sym]) > 1:                           # can't happen (one rel per coin): take neither
                why = BOTH
                self.skip(cand, BOTH, "")
            else:
                why = self.enter(cand, time.time())
            taken += not why
            self.log_cand(time.time(), cand, why)
        note = (f"median {mkt * 100:+.2f}%, {len(sigs)} signal{'s' if len(sigs) != 1 else ''}, {taken} taken"
                if sigs else f"median {mkt * 100:+.2f}%, no coin {self.c['rel_th'] * 100:g}% away")
        return self.log_check(now, close, time.time() - close, priced, mkt, len(sigs), taken, note)

    def enter(self, x, now):
        """'' when a trade opened, else the reason it was skipped"""
        c, sym, side, name = self.c, x["symbol"], x["side"], x["book"]
        mine = self.pos_of(name)
        if any(p["symbol"] == sym for p in mine):
            return "already open in this coin"
        held = [p for p in self.pos_of(OTHER[name]) if p["symbol"] == sym]
        if held:                                              # no hedge against the other book; no slot used
            self.skip(x, HELD, datetime.fromtimestamp(held[0]["entry_ts"], IST).isoformat(timespec="seconds"))
            return HELD
        if len(mine) >= c["max_open"]:
            return f"no free slot ({c['max_open']} open)"
        p = self.prod.get(sym)
        if not p or not p["step"]:
            return "no product info"
        bal = self.book(name)["balance"]
        free = bal - sum(q["margin"] for q in mine)
        margin = min(bal * c["margin_frac"], free)
        if margin <= 0:
            return "no free margin"
        try:
            ob = self.b.data.orderbook(sym, c["depth"])
        except Exception as ex:  # noqa: BLE001
            return f"order book failed: {str(ex)[:80]}"
        lv = X.our_side(ob, side)
        if not lv:
            return "empty order book"
        touch, step, tick = lv[0][0], p["step"], p["tick"]
        x["best"] = touch
        target = math.floor(margin * c["leverage"] / touch / step + 1e-9) * step
        impact = R.impact_limit(lv, step, c["max_impact"])
        qty = round(min(target, impact), 10)
        x.update(qty_target=round(target, 10), qty_impact=impact)
        if qty * touch < p["min_notional"] - 1e-9:
            return (f"too little liquidity (0.05% impact limit ${impact * touch:,.0f})" if impact < target
                    else "size below the minimum notional")
        entry, _ = market_fill(lv, qty)
        if not entry:
            return "no fill"
        x.update(avg=entry, filled=qty)
        stop, stop_pct, basis = stop_for(side, entry, x["cstop"], c["stop_cap"], c["stop_floor"], tick)
        x.update(stop=stop, stop_pct=stop_pct, basis=basis)
        notional = qty * entry
        mg = notional / c["leverage"]
        t_fill = time.time()
        sig_slip = signed_slip(side, x["close"], entry, True)
        imp = signed_slip(side, touch, entry, True)
        x.update(sig_slip=sig_slip, impact=imp)
        nft = 0
        try:
            nft = int((self.req("/fapi/v1/premiumIndex", {"symbol": sym}) or {}).get("nextFundingTime") or 0)
        except Exception as ex:  # noqa: BLE001
            log.warning("MOM15 premiumIndex %s: %s", sym, ex)
        pos = {"book": name, "symbol": sym, "side": side, "candle": x["candle"], "signal": x["close"], "r15": x["r15"],
               "market": x["market"], "rel": x["rel"], "qvol": x["qvol"], "entry_ts": t_fill, "entry": entry,
               "touch": touch, "qty_target": x["qty_target"], "qty": qty, "notional": notional, "margin": mg,
               "init_stop": stop, "stop": stop, "stop_pct": stop_pct, "basis": basis, "cstop": x["cstop"],
               "be_at": None, "best": entry, "trail": trail_level(side, entry, c["trail"]), "active": stop,
               "active_kind": "STOP", "exit_by": t_fill + c["hold_s"], "last": entry, "sig_slip": sig_slip,
               "impact": imp, "nft": nft, "funded_to": int(t_fill * 1000), "f_try": 0, "funding": 0.0,
               "n_funding": 0, "liq": R.liq_price(side.lower(), entry, c["leverage"], c["mmr"])}
        self.st["pos"].append(pos)
        self.b.save_state()
        self.b.event("MOM_ENTRY", book=name, symbol=sym, side=side.lower(), entry=round(entry, 10),
                     stop=round(stop, 10), rel=round(x["rel"], 5), notional=round(notional, 2),
                     entry_vs_signal_pct=round(sig_slip, 4), exit_by=datetime.fromtimestamp(pos["exit_by"], IST)
                     .isoformat(timespec="seconds"))
        part = "" if qty >= x["qty_target"] - 1e-12 else f" ({qty:g} of {x['qty_target']:g} wanted, 0.05% impact limit)"
        self.b.tg.send(f"{TAG[name]} [PAPER] {side} {sym}\n"
                       f"15 min {x['r15'] * 100:+.1f}% vs market {x['market'] * 100:+.2f}% (rel {x['rel'] * 100:+.1f}%)"
                       f" at the {hm(x['candle'])} IST close\n"
                       f"Entry {entry:.6g} at market (5m close {x['close']:.6g}, {sig_slip:+.3f}%; book impact "
                       f"{imp:+.3f}%) | size ${notional:,.0f}{part} (margin ${mg:,.0f} x {c['leverage']:g}x)\n"
                       f"Stop {stop:.6g} ({stop_pct:.2f}%, {basis}) | breakeven at "
                       f"{entry * (1 + (c['be_at'] if side == 'LONG' else -c['be_at'])):.6g}, trail "
                       f"{c['trail'] * 100:g}% | out by {dhm(pos['exit_by'])} IST\n"
                       f"Close by hand: /mmclose {sym} {side.lower()}")
        log.info("MOM15 ENTRY %s %s %s @ %.6g qty %.6g (signal %.6g, %+.3f%%) stop %.6g", name, side, sym, entry, qty,
                 x["close"], sig_slip, stop)
        return ""

    def skip(self, x, reason, other_entry):
        """MOM_SKIP: log only (no Telegram); counted per book per New York day for the day summary"""
        name = x["book"]
        self.b.event("MOM_SKIP", book=name, symbol=x["symbol"], side=x["side"].lower(), rel_pct=round(x["rel"] * 100, 3),
                     reason=reason, other_book=OTHER[name], other_entry_ist=other_entry)
        log.info("MOM15 SKIP %s %s %s rel %+.2f%%: %s", name, x["side"], x["symbol"], x["rel"] * 100, reason)
        sk = self.st.setdefault("skips", {})
        day = datetime.now(NY).strftime("%Y-%m-%d")
        sk.setdefault(day, {}).setdefault(name, 0)
        sk[day][name] += 1
        for d in sorted(sk)[:-14]:                            # keep two weeks of daily counts
            sk.pop(d)
        tot = self.st.setdefault("skips_total", {})
        tot[name] = tot.get(name, 0) + 1

    def report_lines(self, day=None):
        """day summary lines (bot.report): one per book; day = New York date, None = since the split"""
        out = []
        for name in BOOKS:
            bk = self.book(name)
            if day:
                rows = [r for r in self._read(os.path.join(SUB[name], "trades.csv"))
                        if r.get("exit_time_ist") and datetime.strptime(r["exit_time_ist"], "%Y-%m-%d %H:%M:%S")
                        .replace(tzinfo=IST).astimezone(NY).strftime("%Y-%m-%d") == day]
                net = sum(float(r.get("net_pnl") or 0) for r in rows)
                n_sk = (self.st.get("skips") or {}).get(day, {}).get(name, 0)
                extra = f"{len(rows)} trades | P&L ${net:+.2f}"
            else:
                n_sk = (self.st.get("skips_total") or {}).get(name, 0)
                extra = f"{bk['trades']} trades, {bk['wins']} wins | P&L ${bk['balance'] - bk['start']:+.2f}"
            out.append(f"{name}: {extra} | balance ${bk['balance']:.2f} | {len(self.pos_of(name))} open | "
                       f"skipped {n_sk} (coin held by the other book)")
        return out

    def check_exits(self, now):
        px_all = self.b.all_prices(max_age=max(1.0, self.c["price_every_s"] - 1))
        for p in list(self.st["pos"]):
            px = px_all.get(p["symbol"])
            self.funding(p, now)
            if not px:
                if now >= p["exit_by"] + 120:
                    self.close(p, now, "TIME", p["last"])
                continue
            p["last"] = px
            if liq_hit(p["side"], px, p["liq"]):
                self.close(p, now, "LIQUIDATED", px)
                continue
            if update_stops(p, px, self.c, now):
                self.be_msg(p)
            if stop_hit(p["side"], px, p["active"]):
                self.close(p, now, p["active_kind"], px, level=p["active"])
            elif now >= p["exit_by"]:
                self.close(p, now, "TIME", px)
        self.b.save_state()

    def be_msg(self, p):
        self.b.event("MOM_BE", book=p["book"], symbol=p["symbol"], side=p["side"].lower(), stop=round(p["stop"], 10),
                     best=round(p["best"], 10))
        self.b.tg.send(f"{TAG[p['book']]} [PAPER] {p['symbol']}: stop moved to breakeven\n"
                       f"Best {p['best']:.6g} ({fav(p['side'], p['entry'], p['best']) * 100:+.1f}% from the entry "
                       f"{p['entry']:.6g}) -> stop {p['stop']:.6g} (entry {'+' if p['side'] == 'LONG' else '-'}"
                       f"{self.c['be_lock'] * 100:g}%) | trail {p['trail']:.6g}")
        log.info("MOM15 BREAKEVEN %s %s stop %.6g", p["book"], p["symbol"], p["stop"])

    def funding(self, p, now):
        """every settlement passed while open since the last one counted: the real rate, paid or received"""
        if not p.get("nft") or now * 1000 < p["nft"] + 30_000 or now - p.get("f_try", 0) < 30:
            return
        p["f_try"] = now
        try:
            d = self.req("/fapi/v1/fundingRate", {"symbol": p["symbol"], "startTime": p["funded_to"] + 1,
                                                  "endTime": int(now * 1000), "limit": 100})
        except Exception as ex:  # noqa: BLE001
            log.warning("MOM15 fundingRate %s: %s", p["symbol"], ex)
            return
        recs = sorted((r for r in d or [] if p["funded_to"] < int(r.get("fundingTime") or 0) <= now * 1000),
                      key=lambda r: int(r["fundingTime"]))
        for r in recs:
            rate = float(r["fundingRate"])
            mark = float(r.get("markPrice") or 0) or p["last"] or p["entry"]
            pay = funding_paid(p["side"], p["qty"], mark, rate)
            p["funding"] += pay
            p["n_funding"] = p.get("n_funding", 0) + 1
            p["funded_to"] = int(r["fundingTime"])
            tot = self.st["totals"][p["book"]]
            tot["funding"] = round(tot["funding"] + pay, 8)
            bk = self.book(p["book"])
            bk["balance"] = round(bk["balance"] - pay, 8)
            log.info("MOM15 %s %s funding %.4f%% at %s: %+.4f", p["book"], p["symbol"], rate * 100,
                     ist(int(r["fundingTime"]) / 1000), pay)
        if recs or now * 1000 > p["nft"] + 600_000:           # counted (or not published after 10 min: the next one
            try:                                              # catches up from funded_to)
                nft = int((self.req("/fapi/v1/premiumIndex", {"symbol": p["symbol"]}) or {})
                          .get("nextFundingTime") or 0)
                p["nft"] = nft if nft > now * 1000 else p["nft"] + 3600_000
            except Exception as ex:  # noqa: BLE001
                log.warning("MOM15 premiumIndex %s: %s", p["symbol"], ex)

    def close(self, p, now, reason, px, level=None):
        if p not in self.st["pos"]:
            return None
        c, side, qty, name = self.c, p["side"], p["qty"], p["book"]
        touch, avg, held = None, None, False
        try:
            bids, asks = self.b.data.orderbook(p["symbol"], c["depth"])
            levels = bids if side == "LONG" else asks           # a long's exit sells into the bids
            if levels:
                touch = levels[0][0]
                avg, held = market_fill(levels, qty)
        except Exception as ex:  # noqa: BLE001
            log.warning("MOM15 exit book %s: %s", p["symbol"], ex)
        if reason == "LIQUIDATED":
            ref = exit_px = p["liq"]
        elif level is not None:                                  # stop / breakeven / trail: never better than the level
            ref = worse(side, level, px)
            exit_px = worse(side, ref, avg) if avg else ref
        else:
            ref = px
            exit_px = avg or px
        gross, fees, net = pnl(side, p["entry"], exit_px, qty, c["taker_fee"], p["margin"], p["funding"])
        if reason == "LIQUIDATED":
            net = -p["margin"]
        bk = self.book(name)
        self.st["pos"].remove(p)
        bal0 = bk["balance"] + p["funding"]                     # the balance before this trade's funding
        bk["balance"] = round(bk["balance"] + net + p["funding"], 8)   # funding is already in the balance
        bk["trades"] = bk.get("trades", 0) + 1
        bk["wins"] = bk.get("wins", 0) + (1 if net > 0 else 0)
        tot = self.st["totals"][name]
        tot["fees"] = round(tot["fees"] + fees, 8)
        pct = net / p["margin"] * 100 if p["margin"] else 0.0
        pct_bal = net / bal0 * 100 if bal0 else 0.0
        x_ref = signed_slip(side, ref, exit_px, False)
        x_imp = signed_slip(side, touch, exit_px, False)
        slip_usd = ((p.get("impact") or 0) / 100 * p["touch"] * qty + (x_imp or 0) / 100 * (touch or 0) * qty)
        hold_h = (now - p["entry_ts"]) / 3600
        row = {"book": name, "symbol": p["symbol"], "side": side, "signal_close_ist": ist(p["candle"]),
               "signal_price": f8(p["signal"]), "rel_pct": f4(p["rel"] * 100), "r15_pct": f4(p["r15"] * 100),
               "market_pct": f4(p["market"] * 100), "qvol_30d": f"{p['qvol']:.0f}",
               "entry_time_ist": ist(p["entry_ts"]), "entry": f8(p["entry"]), "entry_touch": f8(p["touch"]),
               "entry_vs_signal_pct": f4(p["sig_slip"]), "entry_impact_pct": f4(p["impact"]),
               "qty_target": f8(p["qty_target"]), "qty": f8(qty), "notional": f"{p['notional']:.2f}",
               "margin": f"{p['margin']:.2f}", "init_stop": f8(p["init_stop"]), "init_stop_pct": f4(p["stop_pct"]),
               "stop_basis": p["basis"], "liq_price": f8(p["liq"]),
               "be_armed_ist": ist(p["be_at"]) if p.get("be_at") else "", "best_price": f8(p["best"]),
               "best_pct": f4(fav(side, p["entry"], p["best"]) * 100), "final_stop": f8(p["stop"]),
               "trail_at_exit": f8(p.get("trail")), "exit_time_ist": ist(now), "exit": f8(exit_px),
               "exit_reason": reason, "exit_ref": f8(ref), "exit_touch": f8(touch), "exit_vs_ref_pct": f4(x_ref),
               "exit_impact_pct": f4(x_imp), "book_held_all": "yes" if held else "no", "hold_h": f"{hold_h:.2f}",
               "fees": f"{fees:.6f}", "funding_usd": f"{p['funding']:.6f}",
               "funding_settlements": p.get("n_funding", 0), "gross_pnl": f"{gross:.4f}", "net_pnl": f"{net:.4f}",
               "net_pct_margin": f"{pct:.3f}", "net_pct_balance": f"{pct_bal:.4f}", "slip_usd": f"{slip_usd:.4f}",
               "balance_after": f"{bk['balance']:.4f}"}
        self._append(os.path.join(SUB[name], "trades.csv"), TRADE_COLS, row)
        self.trades_csv(p, now, reason, exit_px, gross, fees, net, bk["balance"], pct, touch, ref, x_ref, x_imp)
        self.b.event("MOM_EXIT", book=name, symbol=p["symbol"], side=side.lower(), reason=reason,
                     exit_price=round(exit_px, 10), entry=round(p["entry"], 10), net_pnl_usd=round(net, 4),
                     fees=round(fees, 6), funding_usd=round(p["funding"], 6),
                     exit_vs_ref_pct=None if x_ref is None else round(x_ref, 4), balance=round(bk["balance"], 4))
        self.b.tg.send(f"{TAG[name]} [PAPER] EXIT {side} {p['symbol']} ({reason})\n"
                       f"Entry {p['entry']:.6g} -> exit {exit_px:.6g} | best "
                       f"{fav(side, p['entry'], p['best']) * 100:+.1f}% | held {hold_h:.1f} h\n"
                       f"P&L ${net:+,.2f} ({pct:+.2f}% of margin; fees ${fees:.2f}, funding ${-p['funding']:+.4f})\n"
                       f"Book impact: entry {p['impact']:+.3f}%, exit "
                       + (f"{x_imp:+.3f}%" if x_imp is not None else "n/a")
                       + ("" if held or reason == "LIQUIDATED" else " (depth too thin, rest at the last level)") + "\n"
                       f"Balance ${bk['balance']:,.2f}")
        log.info("MOM15 EXIT %s %s %s (%s) @ %.6g net %.4f balance %.2f", name, side, p["symbol"], reason, exit_px,
                 net, bk["balance"])
        self.b.save_state()
        return net

    # ---- day summary (31 Dec 2026), sent with the bot's own at the New York date change ----
    def daily(self, now):
        today = datetime.fromtimestamp(now, NY).strftime("%Y-%m-%d")
        prev = self.st.get("day_sent")
        if prev == today:
            return
        self.st["day_sent"] = today
        self.b.save_state()
        if prev:
            self.b.tg.send(f"MOMENTUM 15M day summary {prev} (New York date)\n" + "\n".join(
                f"{TAG[n]} {x}" for n, x in zip(BOOKS, self.report_lines(prev))))

    # ---- weekly report ----
    def weekly(self, now):
        ws = week_start(now)
        key = ws.strftime("%Y-%m-%d")
        if self.st.get("week_sent") == key:
            return
        if self.st.get("week_sent") is None:                 # first start: the first report is next Monday
            self.st["week_sent"] = key
            return
        self.st["week_sent"] = key
        lo = (ws - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
        hi = ws.strftime("%Y-%m-%d %H:%M:%S")
        lines = [f"MOMENTUM 15M week {lo[:10]} - {hi[:10]} (to Monday 09:00 IST)"]
        for name in BOOKS:
            rows = [r for r in self._read(os.path.join(SUB[name], "trades.csv"))
                    if lo <= r.get("exit_time_ist", "") < hi]
            if not rows:
                lines.append(f"{TAG[name]}: no trades, balance ${self.book(name)['balance']:,.2f}")
                continue
            s = book_stats(rows, float(rows[0]["balance_after"]) - float(rows[0]["net_pnl"]))
            imp = [float(r[k]) for r in rows for k in ("entry_impact_pct", "exit_impact_pct") if r.get(k)]
            lines.append(f"{TAG[name]}: {s['trades']} trades, {s['wins']} won, net ${s['net']:+,.2f}, funding "
                         f"${-s['funding']:+,.2f}, avg book impact per fill "
                         f"{(sum(imp) / len(imp) if imp else 0):+.3f}%, balance ${self.book(name)['balance']:,.2f}")
        self.b.tg.send("\n".join(lines))

    # ---- logs ----
    def _read(self, name):
        try:
            with open(os.path.join(self.dir, name), newline="") as fh:
                return list(csv.DictReader(fh))
        except FileNotFoundError:
            return []

    def _append(self, name, cols, row):
        path = os.path.join(self.dir, name)
        new = not os.path.exists(path)
        with open(path, "a", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore")
            if new:
                w.writeheader()
            w.writerow(row)

    def log_check(self, now, close, late, priced, mkt, n, taken, note):
        self.st["last_check"] = {"time": datetime.fromtimestamp(now, IST).isoformat(timespec="seconds"),
                                 "candle": hm(close), "note": note}
        self._append("checks.csv", CHECK_COLS, {
            "check_time_ist": ist(now), "candle_close_ist": ist(close), "late_s": f"{late:.1f}", "priced": priced,
            "market_pct": f4(None if mkt is None else mkt * 100), "signals": n, "taken": taken, "note": note})
        log.info("MOM15 check %s IST: %s", hm(close), note)

    def log_cand(self, now, x, why):
        self._append("candidates.csv", CAND_COLS, {
            "time_ist": ist(now), "candle_close_ist": ist(x["candle"]), "book": x["book"], "symbol": x["symbol"],
            "side": x["side"], "close": f8(x["close"]), "r15_pct": f4(x["r15"] * 100),
            "market_pct": f4(x["market"] * 100), "rel_pct": f4(x["rel"] * 100), "qvol_30d": f"{x['qvol']:.0f}",
            "stop_candles": f8(x["cstop"]), "stop": f8(x.get("stop")),
            "stop_pct": f4(x.get("stop_pct") if x.get("stop_pct") is not None else
                           abs(x["close"] - x["cstop"]) / x["close"] * 100),
            "stop_basis": x.get("basis", ""), "taken": "no" if why else "yes", "reason": why,
            "best_price": f8(x.get("best")), "entry_avg": f8(x.get("avg")), "entry_vs_signal_pct": f4(x.get("sig_slip")),
            "entry_impact_pct": f4(x.get("impact")), "qty_target": f8(x.get("qty_target")),
            "qty_impact": f8(x.get("qty_impact")), "qty_filled": f8(x.get("filled"))})
        log.info("MOM15 signal %s %s %s rel %+.2f%%: %s", x["book"], x["side"], x["symbol"], x["rel"] * 100,
                 why or "TAKEN")

    def trades_csv(self, p, now, reason, exit_px, gross, fees, net, balance, pct, touch, ref, x_ref, x_imp):
        """one row in the bot's trades.csv (its existing header and slippage columns), strategy = the book"""
        path = self.b.trades_file
        try:
            with open(path, newline="") as fh:
                head = next(csv.reader(fh), [])
        except FileNotFoundError:
            head = []
        if not head:
            return
        qty, name = p["qty"], p["book"]
        vals = {"open_time_ist": datetime.fromtimestamp(p["entry_ts"], IST).strftime("%Y-%m-%d %H:%M IST"),
                "close_time_ist": datetime.fromtimestamp(now, IST).strftime("%Y-%m-%d %H:%M IST"), "mode": "PAPER",
                "symbol": p["symbol"], "side": p["side"], "contracts": f"{qty:.8g}", "entry": f8(p["entry"]),
                "stop_loss": f8(p["stop"]), "take_profit": "trail", "exit_price": f8(exit_px), "exit_reason": reason,
                "gross_pnl_usd": round(gross, 4), "est_fees_usd": round(fees, 4), "net_pnl_usd": round(net, 4),
                "net_pnl_inr": round(self.b.inr(net), 2), "exit_estimated": True, "strategy": name,
                "book_balance_usd": round(balance, 4), "pnl_pct_margin": round(pct, 3), "strategy_name": name,
                "entry_ref": f8(p["touch"]), "entry_avg": f8(p["entry"]),
                "entry_slip_pct": "" if p["impact"] is None else round(p["impact"], 4),
                "entry_slip_usd": round((p["impact"] or 0) / 100 * p["touch"] * qty, 4), "entry_children": 1,
                "qty_intended": f8(p["qty_target"]), "qty_filled": f8(qty),
                "liq_capped": "yes" if qty < p["qty_target"] - 1e-12 else "no",
                "exit_ref": f8(touch), "exit_avg": f8(exit_px),
                "exit_slip_pct": "" if x_imp is None else round(x_imp, 4),
                "exit_slip_usd": "" if x_imp is None else round(x_imp / 100 * touch * qty, 4),
                "exit_children": 1, "exit_slip_estimated": "yes", "exit_type": "market", "exit_trigger": f8(ref),
                "exit_trigger_slip_pct": "" if x_ref is None else round(x_ref, 4),
                "exit_trigger_slip_usd": "" if x_ref is None else round(x_ref / 100 * ref * qty, 4),
                "setup": (f"15 min {p['r15'] * 100:+.2f}% vs market median {p['market'] * 100:+.2f}% (rel "
                          f"{p['rel'] * 100:+.2f}%) at the {ist(p['candle'])} IST 5m close {p['signal']:.8g} | entry "
                          f"at market {p['sig_slip']:+.4f}% vs the close | stop {p['init_stop']:.8g} "
                          f"({p['stop_pct']:.2f}%, {p['basis']})"
                          + (f", breakeven {ist(p['be_at'])}" if p.get("be_at") else "")
                          + f" | best {fav(p['side'], p['entry'], p['best']) * 100:+.2f}% | notional "
                          f"${p['notional']:,.2f}, margin ${p['margin']:,.2f} | funding ${p['funding']:+.4f} "
                          f"({p.get('n_funding', 0)} settlements)")}
        with open(path, "a", newline="") as fh:
            csv.writer(fh).writerow([vals.get(k, "") for k in head])

    # ---- commands ----
    def command(self, text):
        parts = text.split()
        if parts[0].lower().split("@")[0] == "/mm":
            return "\n".join(self.status_lines())
        if len(parts) < 2:
            return "Usage: /mmclose SYMBOL [long|short] (e.g. /mmclose DOGEUSDT) or /mmclose all [long|short]"
        want = parts[1].upper()
        if want != "ALL" and not want.endswith("USDT"):
            want += "USDT"
        only = parts[2].upper() if len(parts) > 2 else ""
        if only and only not in ("LONG", "SHORT"):
            return "The third word must be long or short (the book), e.g. /mmclose DOGEUSDT short"
        hit = [p for p in self.st["pos"] if (want == "ALL" or p["symbol"] == want) and (not only or p["side"] == only)]
        if not hit:
            return "MOMENTUM 15M: no open position" + ("" if want == "ALL" else f" in {want}") + "."
        now = time.time()
        px_all = self.b.all_prices(max_age=2)
        out = []
        for p in hit:
            px = px_all.get(p["symbol"]) or p.get("last") or p["entry"]
            net = self.close(p, now, "MANUAL", px)
            out.append(f"{TAG[p['book']]} {p['symbol']} closed (paper), P&L ${net:+,.2f}")
        return "\n".join(out)

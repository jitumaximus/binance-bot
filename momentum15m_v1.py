"""
30 Dec 2026: THE RETIRED v1 (60-min exit), kept unchanged ONLY for tools/mom15_split.py, which closes its last open
trades at market ("MANUAL CLOSE (reset)") before the book is retired as "MOMENTUM 15M v1 (60-min exit)". bot.py
no longer imports it; the running books are momentum15m.py (MOMENTUM 15M LONG / SHORT).

MOMENTUM 15M (19 Dec 2026): one $1,000 PAPER book, long and short, 5x isolated. PAPER ONLY: no order is ever sent
(refuses live, like funding_flush.py / breadth4h.py); started by bot.py when MOM15_ENABLED=1 (default) in paper mode on
EXCHANGE=binance.

Idea: a coin that moves far more than the whole market in 15 minutes tends to keep going for the next hour. Backtest
(Binance top-100 perps, Jun 2025 - Nov 2026): ~7 trades a day, +0.38% a trade after 0.19% cost; the edge is gone at
~0.5% round trip, so this book's main job is to MEASURE the real slippage.

Universe: on the 1st of each month 00:00 UTC (and at the first start, for the current month) the top 100 TRADING USDT
perpetuals by average daily QUOTE volume over the 30 full UTC days before the 1st (1d klines), stablecoins / pegged
tokens, BTCDOM and gold / silver tokens out (wild.py's exclusions). Saved in state.

Signal, at every 5m close (24/7), ~3 s after it: one 5m klines call per universe coin (limit 6, in parallel).
  r15 = close of the 5m candle just closed / close of the candle 3 before it - 1
  market = median r15 of all universe coins with both candles; rel = r15 - market.
  rel >= +10% -> LONG; rel <= -10% -> SHORT (with the move). Skipped: coin already open here, no free slot (max 4),
  fewer than 50 coins priced, the check more than 60 s late (bot busy / down).
  Several signals on one close: the highest 24h quote volume first.
Entry: at once, capped IOC limits (execution.run_entry on the live depth, PaperVenue): limit = signal price (the 5m
  close) +/- 0.1%, children of what rests at the best level, partial fills kept, nothing inside the cap = no trade.
  Size: margin 25% of the book's balance (never more than the free margin) x 5x, capped by the existing order-book
  rule: the quantity whose average fill stays within 0.05% of the best price (rsi1h.impact_limit, 50 levels).
Stop: long = lowest low of the last 3 closed 5m candles (short: highest high), then capped at 5% from the average
  entry and floored at 0.3%. Checked on the last price every 3 s; exit at market.
Exit: 60 min after entry at market. No target, no trail, no breakeven. Market exits are walked through the live
  depth (50 levels): that average is the paper fill. A loss is never more than the trade's margin.
Funding: a trade open over its coin's settlement pays / receives the real rate (/fapi/v1/fundingRate), in the balance.
Costs: taker 0.05% + 18% GST per fill; the slippage is the real book's.
Logs: data/mom15/candidates.csv (every signal, taken or not, why: r15, market, rel, stop %, 24h volume, fill);
  data/mom15/trades.csv (each trade: entry vs the 5m close, exit vs the trigger (stop / the price at the 60-min
  mark), fees, round-trip cost); trades.csv (strategy MOMENTUM 15M, the existing slippage columns);
  data/mom15/checks.csv (one line per 5m check); events.jsonl MOM_ENTRY / MOM_EXIT. State: state.json "mom15".
Telegram: entry, exit; Monday 09:00 IST the past week's average round-trip slippage + fees per trade;
  /mm (status), /mmclose SYMBOL | all.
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
BOOK = "MOMENTUM 15M"
BOOKS = (BOOK,)
M5 = 300
DAY = 86400
CAND_COLS = ["time_ist", "candle_close_ist", "symbol", "side", "close", "r15_pct", "market_pct", "rel_pct",
             "stop_candles", "stop", "stop_pct", "stop_basis", "qvol_24h", "taken", "reason", "best_price",
             "entry_cap", "entry_avg", "entry_vs_signal_pct", "qty_target", "qty_impact", "qty_filled", "children"]
TRADE_COLS = ["symbol", "side", "signal_close_ist", "signal_price", "r15_pct", "market_pct", "rel_pct", "entry_time_ist",
              "best_price", "entry_cap", "entry", "entry_vs_signal_pct", "entry_vs_best_pct", "entry_children",
              "qty_target", "qty_filled", "notional", "margin", "stop", "stop_pct", "stop_basis", "exit_time_ist",
              "exit_reason", "exit_trigger", "exit_touch", "exit", "exit_vs_trigger_pct", "exit_vs_touch_pct",
              "book_held_all", "fees", "fees_pct", "funding", "gross_pnl", "net_pnl", "pnl_pct_margin",
              "roundtrip_slip_pct", "roundtrip_cost_pct", "balance_after"]
CHECK_COLS = ["check_time_ist", "candle_close_ist", "late_s", "priced", "market_pct", "signals", "taken", "note"]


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
        margin_frac=f("MOM15_MARGIN_FRAC", 0.25), leverage=f("MOM15_LEVERAGE", 5), max_open=int(f("MOM15_MAX_OPEN", 4)),
        hold_s=int(f("MOM15_HOLD_MIN", 60) * 60), stop_cap=f("MOM15_STOP_CAP", 0.05), stop_floor=f("MOM15_STOP_FLOOR", 0.003),
        entry_cap=f("MOM15_ENTRY_CAP", 0.001), max_impact=f("MOM15_MAX_IMPACT", 0.0005),
        depth=int(f("MOM15_DEPTH", 50)), max_children=int(f("MOM15_MAX_CHILDREN", 20)),
        taker_fee=f("MOM15_TAKER_FEE", 0.0005) * 1.18, price_every_s=f("MOM15_PRICE_EVERY_S", 3),
        workers=int(f("MOM15_WORKERS", 8)))


# ---------------- pure rules (unit-tested) ----------------
def month_start(ts):
    d = datetime.fromtimestamp(ts, timezone.utc)
    return int(datetime(d.year, d.month, 1, tzinfo=timezone.utc).timestamp())


def top_by_volume(days, m_start, top=100, n_days=30):
    """days: {symbol: {day open (s): quote volume}} -> the top symbols by average daily quote volume over the n_days
    full UTC days before m_start (the days a coin has in that window)."""
    lo = m_start - n_days * DAY
    avg = {}
    for s, d in days.items():
        v = [q for t, q in d.items() if lo <= int(t) < m_start]
        if v:
            avg[s] = sum(v) / len(v)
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
    """the last 3 closed candles' lowest low (long) / highest high (short)"""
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


def week_summary(rows):
    """rows of data/mom15/trades.csv -> the averages per trade (None when no trades)"""
    def avg(k):
        v = [float(r[k]) for r in rows if r.get(k) not in (None, "")]
        return sum(v) / len(v) if v else None
    if not rows:
        return None
    return {"trades": len(rows), "entry": avg("entry_vs_signal_pct"), "exit": avg("exit_vs_trigger_pct"),
            "fees": avg("fees_pct"), "slip": avg("roundtrip_slip_pct"), "cost": avg("roundtrip_cost_pct"),
            "net": sum(float(r["net_pnl"]) for r in rows),
            "wins": sum(1 for r in rows if float(r["net_pnl"]) > 0)}


def ist(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%Y-%m-%d %H:%M:%S")


def hm(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%H:%M")


def f8(x):
    return "" if x is None else f"{x:.8g}"


def f4(x):
    return "" if x is None else f"{x:.4f}"


# ---------------- the book ----------------
class Momentum:
    def __init__(self, bot, cfg=None):
        self.b = bot
        self.c = cfg or load_cfg()
        self.dir = os.path.join(bot.cfg["data_dir"], "data", "mom15")
        os.makedirs(self.dir, exist_ok=True)
        self._t = {"qv": 0, "px": 0, "info": 0}
        self.qvol, self.prod = {}, {}
        self.sleep = time.sleep
        st = bot.state.setdefault("mom15", {})
        st.setdefault("pos", [])
        st.setdefault("universe", None)
        st.setdefault("done", 0)                 # the last 5m close checked
        st.setdefault("last_check", None)
        st.setdefault("fees_total", 0.0)
        st.setdefault("funding_total", 0.0)
        st.setdefault("week_sent", None)

    @property
    def st(self):
        return self.b.state["mom15"]

    def book(self):
        if BOOK not in (self.b.state.get("books") or {}):
            self.ensure_books()
        return self.b.state["books"][BOOK]

    def ensure_books(self):
        if self.b.state.get("books") is None:
            self.b.state["books"] = {}
        if BOOK not in self.b.state["books"]:
            nb = self.b.new_book(round(self.c["start_balance"], 4))
            nb["since"] = datetime.now(IST).isoformat(timespec="seconds")
            nb["kind"] = "mom15"
            self.b.state["books"][BOOK] = nb
            self.b.save_state()

    def startup_line(self):
        u = self.st.get("universe") or {}
        return (f"\n{BOOK} [PAPER]: ${self.book()['balance']:.2f}, {len(self.st['pos'])} open | top "
                f"{self.c['top_n']} perps ({u.get('month', 'universe at the first check')}), every 5m close: 15-min "
                f"move vs the market median >= {self.c['rel_th'] * 100:g}% -> with the move | IOC within "
                f"{self.c['entry_cap'] * 100:g}% of the close | stop 3 candles ({self.c['stop_floor'] * 100:g}-"
                f"{self.c['stop_cap'] * 100:g}%), out after {self.c['hold_s'] // 60} min | margin "
                f"{self.c['margin_frac'] * 100:g}% x {self.c['leverage']:g}x, max {self.c['max_open']}")

    def status_lines(self):
        now = time.time()
        bk = self.book()
        out = [f"{BOOK}: ${bk['balance']:.2f} (start ${bk['start']:.0f}), {bk['trades']} trades, {bk['wins']} won, "
               f"{len(self.st['pos'])} open"]
        lc = self.st.get("last_check") or {}
        if lc:
            out.append(f"  last check {lc.get('candle', '')} IST: {lc.get('note', '')}")
        for p in self.st["pos"]:
            out.append(f"  {p['side']} {p['symbol']} @ {p['entry']:.6g} stop {p['stop']:.6g} | out in "
                       f"{max(0, int(p['exit_by'] - now)) // 60} min (by {hm(p['exit_by'])} IST)")
        return out

    # ---- market data ----
    def req(self, path, params=None):
        return self.b.data.request("GET", path, params=params)

    def load_qvol(self):
        d = self.req("/fapi/v1/ticker/24hr")
        self.qvol = {x["symbol"]: float(x.get("quoteVolume") or 0) for x in d or [] if isinstance(x, dict)}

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
        top = top_by_volume(days, ms, self.c["top_n"], self.c["uni_days"])
        self.st["universe"] = {"month": datetime.fromtimestamp(ms, timezone.utc).strftime("%Y-%m"), "symbols": top,
                               "built": datetime.fromtimestamp(now, IST).isoformat(timespec="seconds"),
                               "candidates": len(syms)}
        self.b.save_state()
        log.info("MOM15 universe %s: top %d of %d: %s", self.st["universe"]["month"], len(top), len(syms),
                 ", ".join(top))
        return top

    def klines(self, sym):
        raw = self.req("/fapi/v1/klines", {"symbol": sym, "interval": "5m", "limit": self.c["bars"] + 3})
        return parse_klines(raw)

    # ---- the loop ----
    def tick(self, now):
        try:
            if now - self._t["info"] >= 3600 or not self.prod:
                self._t["info"] = now
                self.load_info()
            if now - self._t["qv"] >= 600 or not self.qvol:
                self._t["qv"] = now
                self.load_qvol()
            u = self.st.get("universe") or {}
            if self.prod and u.get("month") != datetime.fromtimestamp(month_start(now), timezone.utc).strftime("%Y-%m"):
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

    def check(self, now, close):
        syms = list((self.st.get("universe") or {}).get("symbols") or [])
        late = now - close
        if not syms:
            return self.log_check(now, close, late, 0, None, 0, 0, "no universe yet")
        if late > self.c["late_s"]:
            return self.log_check(now, close, late, 0, None, 0, 0, f"{late:.0f} s late: skipped")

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
        if len(r) < self.c["min_priced"]:
            return self.log_check(now, close, time.time() - close, len(r), None, 0, 0,
                                  f"only {len(r)} coins priced: skipped")
        mkt, sigs = find_signals(r, self.c["rel_th"])
        sigs.sort(key=lambda x: (-self.qvol.get(x[0], 0), x[0]))
        taken = 0
        for sym, side, r15v, rel in sigs:
            cand = {"symbol": sym, "side": side, "close": bars[sym][-1]["c"], "r15": r15v, "market": mkt, "rel": rel,
                    "cstop": candle_stop(side, bars[sym]), "qvol": self.qvol.get(sym, 0), "candle": close}
            why = self.enter(cand, time.time())
            taken += not why
            self.log_cand(time.time(), cand, why)
        note = (f"median {mkt * 100:+.2f}%, {len(sigs)} signal{'s' if len(sigs) != 1 else ''}, {taken} taken"
                if sigs else f"median {mkt * 100:+.2f}%, no coin {self.c['rel_th'] * 100:g}% away")
        return self.log_check(now, close, time.time() - close, len(r), mkt, len(sigs), taken, note)

    def enter(self, x, now):
        """'' when a trade opened, else the reason it was skipped"""
        c, sym, side = self.c, x["symbol"], x["side"]
        if any(p["symbol"] == sym for p in self.st["pos"]):
            return "already open in this coin"
        if len(self.st["pos"]) >= c["max_open"]:
            return f"no free slot ({c['max_open']} open)"
        p = self.prod.get(sym)
        if not p or not p["step"]:
            return "no product info"
        bal = self.book()["balance"]
        free = bal - sum(q["margin"] for q in self.st["pos"])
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
        best, step, tick = lv[0][0], p["step"], p["tick"]
        x["best"] = best
        cap = X.cap_price(side, x["close"], c["entry_cap"], tick)
        x["cap"] = cap
        target = math.floor(margin * c["leverage"] / best / step + 1e-9) * step
        impact = R.impact_limit(lv, step, c["max_impact"])
        qty = round(min(target, impact), 10)
        x.update(qty_target=round(target, 10), qty_impact=impact)
        if qty * best < p["min_notional"] - 1e-9:
            return (f"too little liquidity (0.05% impact limit ${impact * best:,.0f})" if impact < target
                    else "size below the minimum notional")
        if X.beyond(side, best, cap):
            return f"price ran: best {best:.6g} beyond the cap {cap:.6g}"
        min_units = math.ceil(p["min_notional"] / best / step - 1e-9) * step
        venue = X.PaperVenue(lambda: self.b.data.orderbook(sym, 20))
        r = X.run_entry(venue, side, qty, step, tick, c["entry_cap"], ob, min_units=min_units, sleep=self.sleep,
                        max_children=c["max_children"], cap=cap, sweep=R.walk_price(lv, qty))
        x.update(children=r["children"], filled=r["filled"], avg=r["avg"])
        if r["filled"] < step - 1e-12 or not r["avg"]:
            return "no fill within the cap"
        entry, qty = r["avg"], r["filled"]
        stop, stop_pct, basis = stop_for(side, entry, x["cstop"], c["stop_cap"], c["stop_floor"], tick)
        x.update(stop=stop, stop_pct=stop_pct, basis=basis)
        notional = qty * entry
        mg = notional / c["leverage"]
        fee_in = notional * c["taker_fee"]
        t_fill = time.time()
        sig_slip = signed_slip(side, x["close"], entry, True)
        x["sig_slip"] = sig_slip
        nft = 0
        try:
            nft = int((self.req("/fapi/v1/premiumIndex", {"symbol": sym}) or {}).get("nextFundingTime") or 0)
        except Exception as ex:  # noqa: BLE001
            log.warning("MOM15 premiumIndex %s: %s", sym, ex)
        pos = {"symbol": sym, "side": side, "candle": x["candle"], "signal": x["close"], "r15": x["r15"],
               "market": x["market"], "rel": x["rel"], "qvol": x["qvol"], "entry_ts": t_fill, "entry": entry,
               "best": best, "cap": cap, "children": r["children"], "qty_target": x["qty_target"], "qty": qty,
               "qty_open": qty, "notional": notional, "margin": mg, "fee_in": fee_in, "stop": stop, "orig_stop": stop,
               "stop_pct": stop_pct, "basis": basis, "cstop": x["cstop"], "exit_by": t_fill + c["hold_s"],
               "last": entry, "sig_slip": sig_slip, "best_slip": signed_slip(side, best, entry, True),
               "nft": nft, "funding": 0.0,
               "liq": R.liq_price(side.lower(), entry, c["leverage"], 0.005)}
        self.st["pos"].append(pos)
        self.b.save_state()
        self.b.event("MOM_ENTRY", book=BOOK, symbol=sym, side=side.lower(), entry=round(entry, 10),
                     stop=round(stop, 10), rel=round(x["rel"], 5), notional=round(notional, 2),
                     entry_vs_signal_pct=round(sig_slip, 4), exit_by=datetime.fromtimestamp(pos["exit_by"], IST)
                     .isoformat(timespec="seconds"))
        part = "" if qty >= x["qty_target"] - 1e-12 else f" ({qty:g} of {x['qty_target']:g} wanted"
        part += ("" if not part else (", 0.05% impact limit)" if x["qty_impact"] < x["qty_target"] else ")"))
        self.b.tg.send(f"{BOOK} [PAPER] {side} {sym}\n"
                       f"15 min {x['r15'] * 100:+.1f}% vs market {x['market'] * 100:+.2f}% (rel {x['rel'] * 100:+.1f}%)"
                       f" at the {hm(x['candle'])} IST close\n"
                       f"Entry {entry:.6g} (5m close {x['close']:.6g}, slippage {sig_slip:+.3f}%, {r['children']} IOC)"
                       f" | size ${notional:,.0f}{part} (margin ${mg:,.0f} x {c['leverage']:g}x)\n"
                       f"Stop {stop:.6g} ({stop_pct:.2f}%, {basis}) | out by {hm(pos['exit_by'])} IST\n"
                       f"Close by hand: /mmclose {sym}")
        log.info("MOM15 ENTRY %s %s @ %.6g qty %.6g (signal %.6g, slip %+.3f%%) stop %.6g", side, sym, entry, qty,
                 x["close"], sig_slip, stop)
        return ""

    def check_exits(self, now):
        px_all = self.b.all_prices(max_age=max(1.0, self.c["price_every_s"] - 1))
        for p in list(self.st["pos"]):
            px = px_all.get(p["symbol"])
            if px:
                p["last"] = px
            self.funding(p, now)
            if not px:
                if now >= p["exit_by"] + 120:
                    self.close(p, now, "TIME EXIT (60 min)", p["last"])
                continue
            if stop_hit(p["side"], px, p["stop"]):
                self.close(p, now, "STOP", px, trigger=p["stop"])
            elif now >= p["exit_by"]:
                self.close(p, now, "TIME EXIT (60 min)", px, trigger=px)
        self.b.save_state()

    def funding(self, p, now):
        """a settlement passed while open: the real rate, paid or received"""
        if not p.get("nft") or now * 1000 < p["nft"] + 30_000:
            return
        t = p["nft"]
        try:
            d = self.req("/fapi/v1/fundingRate", {"symbol": p["symbol"], "limit": 1})
            rate = float(d[-1]["fundingRate"]) if d and abs(int(d[-1]["fundingTime"]) - t) < 120_000 else None
            mark = float(d[-1].get("markPrice") or 0) if d else 0
        except Exception as ex:  # noqa: BLE001
            log.warning("MOM15 fundingRate %s: %s", p["symbol"], ex)
            return
        if rate is None:
            if now * 1000 > t + 600_000:
                p["nft"] = 0                                   # not published after 10 min: give up on it
            return
        pay = funding_paid(p["side"], p["qty_open"], mark or p["last"] or p["entry"], rate)
        p["funding"] += pay
        self.st["funding_total"] = round(self.st["funding_total"] + pay, 8)
        self.book()["balance"] = round(self.book()["balance"] - pay, 8)
        p["nft"] = 0
        log.info("MOM15 %s funding %.4f%% at %s: %+.4f", p["symbol"], rate * 100, ist(t / 1000), pay)

    def close(self, p, now, reason, px, trigger=None):
        if p not in self.st["pos"]:
            return None
        c, side, qty = self.c, p["side"], p["qty_open"]
        touch, avg, held = None, None, False
        try:
            bids, asks = self.b.data.orderbook(p["symbol"], c["depth"])
            levels = bids if side == "LONG" else asks           # a long's exit sells into the bids
            if levels:
                touch = levels[0][0]
                avg, held = market_fill(levels, qty)
        except Exception as ex:  # noqa: BLE001
            log.warning("MOM15 exit book %s: %s", p["symbol"], ex)
        exit_px = avg or px
        gross, fees, net = pnl(side, p["entry"], exit_px, qty, c["taker_fee"], p["margin"])
        bk = self.book()
        self.st["pos"].remove(p)
        net_all = max(net - p["funding"], -p["margin"])          # funding is already in the balance
        bk["balance"] = round(bk["balance"] + net_all + p["funding"], 8)
        bk["trades"] = bk.get("trades", 0) + 1
        bk["wins"] = bk.get("wins", 0) + (1 if net_all > 0 else 0)
        self.st["fees_total"] = round(self.st["fees_total"] + fees, 8)
        pct = net_all / p["margin"] * 100 if p["margin"] else 0.0
        trig = trigger if trigger is not None else px
        x_trig = signed_slip(side, trig, exit_px, False)
        x_touch = signed_slip(side, touch, exit_px, False)
        fees_pct = fees / p["notional"] * 100 if p["notional"] else None
        rt_slip = (p["sig_slip"] or 0) + (x_trig or 0)
        row = {"symbol": p["symbol"], "side": side, "signal_close_ist": ist(p["candle"]), "signal_price": f8(p["signal"]),
               "r15_pct": f4(p["r15"] * 100), "market_pct": f4(p["market"] * 100), "rel_pct": f4(p["rel"] * 100),
               "entry_time_ist": ist(p["entry_ts"]), "best_price": f8(p["best"]), "entry_cap": f8(p["cap"]),
               "entry": f8(p["entry"]), "entry_vs_signal_pct": f4(p["sig_slip"]),
               "entry_vs_best_pct": f4(p["best_slip"]), "entry_children": p["children"],
               "qty_target": f8(p["qty_target"]), "qty_filled": f8(qty), "notional": f"{p['notional']:.2f}",
               "margin": f"{p['margin']:.2f}", "stop": f8(p["stop"]), "stop_pct": f4(p["stop_pct"]),
               "stop_basis": p["basis"], "exit_time_ist": ist(now), "exit_reason": reason, "exit_trigger": f8(trig),
               "exit_touch": f8(touch), "exit": f8(exit_px), "exit_vs_trigger_pct": f4(x_trig),
               "exit_vs_touch_pct": f4(x_touch), "book_held_all": "yes" if held else "no", "fees": f"{fees:.6f}",
               "fees_pct": f4(fees_pct), "funding": f"{p['funding']:.6f}", "gross_pnl": f"{gross:.4f}",
               "net_pnl": f"{net_all:.4f}", "pnl_pct_margin": f"{pct:.3f}", "roundtrip_slip_pct": f4(rt_slip),
               "roundtrip_cost_pct": f4(rt_slip + (fees_pct or 0)), "balance_after": f"{bk['balance']:.4f}"}
        self._append("trades.csv", TRADE_COLS, row)
        self.trades_csv(p, now, reason, exit_px, gross, fees, net_all, bk["balance"], pct, touch, trig, x_trig, x_touch)
        self.b.event("MOM_EXIT", book=BOOK, symbol=p["symbol"], side=side.lower(), reason=reason,
                     exit_price=round(exit_px, 10), entry=round(p["entry"], 10), net_pnl_usd=round(net_all, 4),
                     fees=round(fees, 6), exit_vs_trigger_pct=None if x_trig is None else round(x_trig, 4),
                     balance=round(bk["balance"], 4))
        self.b.tg.send(f"{BOOK} [PAPER] EXIT {side} {p['symbol']} ({reason})\n"
                       f"Entry {p['entry']:.6g} -> exit {exit_px:.6g} | P&L ${net_all:+,.2f} ({pct:+.2f}% of margin; "
                       f"fees ${fees:.2f}" + (f", funding ${-p['funding']:+.4f}" if p["funding"] else "") + ")\n"
                       f"Slippage: entry {p['sig_slip']:+.3f}% vs the 5m close, exit "
                       + (f"{x_trig:+.3f}%" if x_trig is not None else "n/a") + " vs the trigger"
                       + ("" if held else " (depth too thin, rest at the last level)") + "\n"
                       f"Balance ${bk['balance']:,.2f}")
        log.info("MOM15 EXIT %s %s (%s) @ %.6g net %.4f balance %.2f", side, p["symbol"], reason, exit_px, net_all,
                 bk["balance"])
        self.b.save_state()
        return net_all

    # ---- weekly slippage report ----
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
        rows = [r for r in self._read("trades.csv") if lo <= r.get("exit_time_ist", "") < hi]
        s = week_summary(rows)
        head = f"{BOOK} week {lo[:10]} - {hi[:10]} (to Monday 09:00 IST)"
        if not s:
            self.b.tg.send(f"{head}: no trades.")
            return
        fmt = lambda v: "n/a" if v is None else f"{v:+.3f}%"  # noqa: E731
        self.b.tg.send(f"{head}: {s['trades']} trades, {s['wins']} won, net ${s['net']:+,.2f}\n"
                       f"Average per trade: entry slippage {fmt(s['entry'])} (vs the 5m close), exit slippage "
                       f"{fmt(s['exit'])} (vs the stop / the price at the 60-min mark), fees {fmt(s['fees'])}\n"
                       f"Round trip: slippage {fmt(s['slip'])} + fees = {fmt(s['cost'])} per trade "
                       f"(the backtest's edge is gone at ~0.5%).")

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
            "time_ist": ist(now), "candle_close_ist": ist(x["candle"]), "symbol": x["symbol"], "side": x["side"],
            "close": f8(x["close"]), "r15_pct": f4(x["r15"] * 100), "market_pct": f4(x["market"] * 100),
            "rel_pct": f4(x["rel"] * 100), "stop_candles": f8(x["cstop"]), "stop": f8(x.get("stop")),
            "stop_pct": f4(x.get("stop_pct") if x.get("stop_pct") is not None else
                           abs(x["close"] - x["cstop"]) / x["close"] * 100),
            "stop_basis": x.get("basis", ""), "qvol_24h": f"{x['qvol']:.0f}", "taken": "no" if why else "yes",
            "reason": why, "best_price": f8(x.get("best")), "entry_cap": f8(x.get("cap")), "entry_avg": f8(x.get("avg")),
            "entry_vs_signal_pct": f4(x.get("sig_slip")), "qty_target": f8(x.get("qty_target")),
            "qty_impact": f8(x.get("qty_impact")), "qty_filled": f8(x.get("filled")), "children": x.get("children", "")})
        log.info("MOM15 signal %s %s rel %+.2f%%: %s", x["side"], x["symbol"], x["rel"] * 100, why or "TAKEN")

    def trades_csv(self, p, now, reason, exit_px, gross, fees, net, balance, pct, touch, trig, x_trig, x_touch):
        """one row in the bot's trades.csv (its existing header and slippage columns)"""
        path = self.b.trades_file
        try:
            with open(path, newline="") as fh:
                head = next(csv.reader(fh), [])
        except FileNotFoundError:
            head = []
        if not head:
            return
        qty = p["qty_open"]
        best_slip_usd = (p["best_slip"] or 0) / 100 * p["best"] * qty
        vals = {"open_time_ist": datetime.fromtimestamp(p["entry_ts"], IST).strftime("%Y-%m-%d %H:%M IST"),
                "close_time_ist": datetime.fromtimestamp(now, IST).strftime("%Y-%m-%d %H:%M IST"), "mode": "PAPER",
                "symbol": p["symbol"], "side": p["side"], "contracts": f"{qty:.8g}", "entry": f8(p["entry"]),
                "stop_loss": f8(p["stop"]), "take_profit": "time", "exit_price": f8(exit_px), "exit_reason": reason,
                "gross_pnl_usd": round(gross, 4), "est_fees_usd": round(fees, 4), "net_pnl_usd": round(net, 4),
                "net_pnl_inr": round(self.b.inr(net), 2), "exit_estimated": True, "strategy": BOOK,
                "book_balance_usd": round(balance, 4), "pnl_pct_margin": round(pct, 3), "strategy_name": BOOK,
                "entry_ref": f8(p["best"]), "entry_avg": f8(p["entry"]),
                "entry_slip_pct": "" if p["best_slip"] is None else round(p["best_slip"], 4),
                "entry_slip_usd": round(best_slip_usd, 4), "entry_children": p["children"],
                "qty_intended": f8(p["qty_target"]), "qty_filled": f8(qty),
                "liq_capped": "yes" if qty < p["qty_target"] - 1e-12 else "no",
                "exit_ref": f8(touch), "exit_avg": f8(exit_px),
                "exit_slip_pct": "" if x_touch is None else round(x_touch, 4),
                "exit_slip_usd": "" if x_touch is None else round(x_touch / 100 * touch * qty, 4),
                "exit_children": 1, "exit_slip_estimated": "yes", "exit_type": "market", "exit_trigger": f8(trig),
                "exit_trigger_slip_pct": "" if x_trig is None else round(x_trig, 4),
                "exit_trigger_slip_usd": "" if x_trig is None else round(x_trig / 100 * trig * qty, 4),
                "setup": (f"15 min {p['r15'] * 100:+.2f}% vs market median {p['market'] * 100:+.2f}% (rel "
                          f"{p['rel'] * 100:+.2f}%) at the {ist(p['candle'])} IST 5m close {p['signal']:.8g} | entry "
                          f"{p['sig_slip']:+.4f}% vs the close (cap {p['cap']:.8g}, {p['children']} IOC) | stop "
                          f"{p['stop']:.8g} ({p['stop_pct']:.2f}%, {p['basis']}) | notional ${p['notional']:,.2f}, "
                          f"margin ${p['margin']:,.2f} | funding ${p['funding']:+.4f} | exit "
                          + ("n/a" if x_trig is None else f"{x_trig:+.4f}%") + " vs the trigger")}
        with open(path, "a", newline="") as fh:
            csv.writer(fh).writerow([vals.get(k, "") for k in head])

    # ---- commands ----
    def command(self, text):
        parts = text.split()
        if parts[0].lower().split("@")[0] == "/mm":
            return "\n".join(self.status_lines())
        if len(parts) < 2:
            return "Usage: /mmclose SYMBOL (e.g. /mmclose DOGEUSDT) or /mmclose all"
        want = parts[1].upper()
        if want != "ALL" and not want.endswith("USDT"):
            want += "USDT"
        hit = [p for p in self.st["pos"] if want == "ALL" or p["symbol"] == want]
        if not hit:
            return f"{BOOK}: no open position" + ("" if want == "ALL" else f" in {want}") + "."
        now = time.time()
        px_all = self.b.all_prices(max_age=2)
        out = []
        for p in hit:
            px = px_all.get(p["symbol"]) or p.get("last") or p["entry"]
            net = self.close(p, now, "MANUAL CLOSE", px, trigger=px)
            out.append(f"{p['symbol']} closed (paper), P&L ${net:+,.2f}")
        return "\n".join(out)

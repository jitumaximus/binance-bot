"""
4H BREADTH BREAKOUT (16 Dec 2026): one $1,000 PAPER book, long and short, 5x isolated. PAPER ONLY: no order is ever
sent (refuses live, like funding_flush.py / wild.py); started by bot.py when BREADTH_ENABLED=1 (default) in paper mode
on EXCHANGE=binance. Replay of these rule functions: tools/breadth4h_replay.py (trading-lab data_binance_2025).

Universe: on the 1st of each month 00:00 UTC (and at the first start, for the current month) the top 50 TRADING USDT
perpetuals, crypto only (wild.py's stablecoin / gold / stock / index exclusions), by average daily QUOTE volume over
the 30 full UTC days before the 1st (1d klines). Saved in state.
Eligible at a check: in the top 50, 24h quoteVolume >= $50M, >= 200 CLOSED 4h candles.

Check: ~15 s after each UTC 4h close (01:30, 05:30, ... IST). 499 4h klines per coin, the unfinished one dropped; the
last closed candle must be the expected one (retried, else the coin is left out). c = that candle.
  ATR14 Wilder (SMA seed), EMA200 on closes (seeded with the first close).
  LONG: close[c] > highest high of the 20 candles before c (c excluded), close[c] > EMA200, ATR14[c] > SMA50(ATR14),
  ATR14[c] > ATR14[c-1]. SHORT: the mirror.
  GATE: same-direction signals / eligible coins >= 25% (coins already held count). Below it: no entries.
Order at each check: 1) trail the stops of open trades, 2) circuit breaker, 3) new entries.
Entries: highest 24h quote volume first, at most 5 open, one per coin; market fill at the live price +/- 0.05%.
  A check more than 10 min late (bot was down): trail only, no entries.
  D = 1.5 x ATR14[c]; skipped if D >= 18% of the price (too close to the 5x liquidation).
  equity = balance + unrealised; n = min(free slots, signals on coins not held); open risk = what each open trade loses
  from entry at its current stop (0 past entry). risk = min(0.75% x equity, (2.25% x equity - open risk) / n).
  qty = risk / D; notional <= 4x equity per trade and <= 3x equity in total; margin = notional / 5 (5x only sets
  the margin, the size is never scaled up to use it).
Exits (prices every 15 s): stop entry -/+ D, filled at the worse of stop and price, 0.05% slippage. At +2.5 x D half
  is closed at market, once (the stop stays). After every 4h close: long stop = max(stop, lowest low of the last 10
  closed candles incl. c) (short mirror), never loosened; price already past it -> closed at once. No target, no time
  limit. Liquidation emulated at 5x (maintenance 0.5%). Circuit breaker: equity > 4% below its 24h high -> no new
  entries for 24 h (exits carry on); persisted.
Costs: taker 0.05% + 18% GST per fill; the REAL funding at each settlement of the coin (paid and received, long and
  short) from /fapi/v1/fundingRate, in the balance when it happens and in the trade's P&L.
Logs: data/breadth4h/checks.csv (every check), data/breadth4h/signals.csv (every coin signal, taken or not, why),
  trades.csv (one row per finished trade, the half exit, fees and funding included; win / loss counted once),
  events.jsonl BREADTH_ENTRY / BREADTH_PARTIAL / BREADTH_EXIT. State: state.json "breadth4h" + books[BOOK].
Telegram: entry, half exit, exit, and one message when the gate passes; /bb (status), /bbclose SYMBOL | all.
Order-book impact (16 Dec 2026, bookimpact.py): at every paper fill (entry, half exit, exit) one 50-level depth
call; the fill is the worse of the 0.05% assumption and the book's price (stops: of the stop fill and the stop vs the
book price); each fill in data/breadth4h/fills.csv (book_slip_pct, book_share_pct, slip_10x_pct, exceeds_book,
slip_used), the trade's in the trades.csv setup text.
"""
import csv
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import bookimpact as BI
import wild

log = logging.getLogger("bot")
IST = ZoneInfo("Asia/Kolkata")
BOOK = "4H BREADTH BREAKOUT"
BOOKS = (BOOK,)
H4 = 4 * 3600
DAY = 86400
CHECK_COLS = ["check_time_ist", "candle_close_ist", "late_s", "eligible", "long", "long_pct", "short", "short_pct",
              "gate", "breaker", "entries", "note"]
FILL_COLS = ["time_ist", "symbol", "side", "fill", "reason", "notional", "assumed_price", "fill_price"] + list(BI.FIELDS)
SIGNAL_COLS = ["check_time_ist", "candle_close_ist", "symbol", "side", "close", "prev20_extreme", "ema200", "atr14",
               "atr_sma50", "qvol_24h", "taken", "reason"]


def load_cfg(env=None):
    e = os.environ if env is None else env

    def f(k, d):
        try:
            return float(e.get(k, d))
        except (TypeError, ValueError):
            return float(d)
    return dict(
        enabled=str(e.get("BREADTH_ENABLED", "1")).strip().lower() in ("1", "true", "yes", "on"),
        start_balance=f("BREADTH_START_BALANCE", 1000), top_n=int(f("BREADTH_TOP_N", 50)),
        uni_days=int(f("BREADTH_UNI_DAYS", 30)), min_qvol=f("BREADTH_MIN_QVOL", 50_000_000),
        min_candles=int(f("BREADTH_MIN_CANDLES", 200)), klines=int(f("BREADTH_KLINES", 499)),
        lookback=int(f("BREADTH_LOOKBACK", 20)), ema_n=int(f("BREADTH_EMA", 200)), atr_n=int(f("BREADTH_ATR", 14)),
        atr_sma=int(f("BREADTH_ATR_SMA", 50)), gate=f("BREADTH_GATE", 0.25), max_open=int(f("BREADTH_MAX_OPEN", 5)),
        stop_atr=f("BREADTH_STOP_ATR", 1.5), max_stop=f("BREADTH_MAX_STOP", 0.18),
        risk=f("BREADTH_RISK", 0.0075), risk_total=f("BREADTH_RISK_TOTAL", 0.0225),
        cap_trade=f("BREADTH_CAP_TRADE_X", 4.0), cap_total=f("BREADTH_CAP_TOTAL_X", 3.0),
        leverage=f("BREADTH_LEVERAGE", 5), mmr=f("BREADTH_MMR", 0.005), half_at=f("BREADTH_HALF_AT_R", 2.5),
        trail_n=int(f("BREADTH_TRAIL_N", 10)), breaker=f("BREADTH_BREAKER", 0.04),
        breaker_s=int(f("BREADTH_BREAKER_H", 24) * 3600), late_s=int(f("BREADTH_LATE_MIN", 10) * 60),
        delay_s=int(f("BREADTH_DELAY_S", 15)), taker_fee=f("BREADTH_TAKER_FEE", 0.0005) * 1.18,
        slip=f("BREADTH_SLIP", 0.0005), price_every_s=f("BREADTH_PRICE_EVERY_S", 15),
        workers=int(f("BREADTH_WORKERS", 4)))


# ---------------- pure rules (unit-tested; also used by tools/breadth4h_replay.py) ----------------
def closed(candles, now_s):
    """candles [{"t" (open, s), ...}] -> only the closed ones (open + 4h <= now)."""
    return [k for k in candles if k["t"] + H4 <= now_s]


def parse_klines(raw):
    return [{"t": int(k[0]) // 1000, "o": float(k[1]), "h": float(k[2]), "l": float(k[3]), "c": float(k[4]),
             "qv": float(k[7])} for k in raw or []]


def ema(vals, n):
    """EMA seeded with the first value (pandas ewm(span=n, adjust=False))."""
    k = 2.0 / (n + 1)
    out, e = [], None
    for v in vals:
        e = v if e is None else e + k * (v - e)
        out.append(e)
    return out


def atr_wilder(cs, n=14):
    """Wilder ATR: TR, the first ATR = SMA of the first n TRs (index n-1), then (prev x (n-1) + TR) / n. None before."""
    out, a, trs = [], None, []
    for i, k in enumerate(cs):
        tr = k["h"] - k["l"] if i == 0 else max(k["h"] - k["l"], abs(k["h"] - cs[i - 1]["c"]),
                                                abs(k["l"] - cs[i - 1]["c"]))
        trs.append(tr)
        if i == n - 1:
            a = sum(trs) / n
        elif i >= n:
            a = (a * (n - 1) + tr) / n
        out.append(a)
    return out


def signal(cs, c=None):
    """cs: closed 4h candles, oldest first; the last is the signal candle. Returns (side or None, info)."""
    c = c or load_cfg({})
    i = len(cs) - 1
    if i + 1 < c["min_candles"] or i < c["lookback"]:
        return None, {"reason": "not enough candles"}
    closes = [k["c"] for k in cs]
    e = ema(closes, c["ema_n"])[i]
    atr = atr_wilder(cs, c["atr_n"])
    win = atr[i - c["atr_sma"] + 1:i + 1]
    if len(win) < c["atr_sma"] or any(a is None for a in win) or atr[i - 1] is None:
        return None, {"reason": "not enough candles for ATR"}
    sma = sum(win) / len(win)
    prev = cs[i - c["lookback"]:i]
    hh, ll = max(k["h"] for k in prev), min(k["l"] for k in prev)
    px = closes[i]
    vol_ok = atr[i] > sma and atr[i] > atr[i - 1]
    info = {"close": px, "hh": hh, "ll": ll, "ema": e, "atr": atr[i], "atr_sma": sma, "atr_prev": atr[i - 1]}
    if px > hh and px > e and vol_ok:
        return "LONG", info
    if px < ll and px < e and vol_ok:
        return "SHORT", info
    return None, info


def gate(n_long, n_short, eligible, th=0.25):
    """{"long_pct", "short_pct", "LONG": passed, "SHORT": passed}"""
    lp = n_long / eligible if eligible else 0.0
    sp = n_short / eligible if eligible else 0.0
    return {"long_pct": lp, "short_pct": sp, "LONG": eligible > 0 and lp >= th, "SHORT": eligible > 0 and sp >= th}


def month_start(ts):
    d = datetime.fromtimestamp(ts, timezone.utc)
    return int(datetime(d.year, d.month, 1, tzinfo=timezone.utc).timestamp())


def top_by_volume(days, m_start, top=50, n_days=30):
    """days: {symbol: {day open (s): quote volume}} -> the top symbols by average daily quote volume over the n_days
    full UTC days before m_start (the days a coin has in that window)."""
    lo = m_start - n_days * DAY
    avg = {}
    for s, d in days.items():
        v = [q for t, q in d.items() if lo <= int(t) < m_start]
        if v:
            avg[s] = sum(v) / len(v)
    return [s for s, _ in sorted(avg.items(), key=lambda x: (-x[1], x[0]))[:top]]


def sizing(equity, price, D, n, open_risk, open_notional, c):
    """(qty, notional, margin, risk) or (None, reason)."""
    if n <= 0:
        return None, "no slot"
    risk = min(c["risk"] * equity, (c["risk_total"] * equity - open_risk) / n)
    if risk <= 0:
        return None, f"risk budget used (open risk ${open_risk:,.2f})"
    qty = risk / D
    notional = min(qty * price, c["cap_trade"] * equity, c["cap_total"] * equity - open_notional)
    if notional <= 0:
        return None, f"total notional cap {c['cap_total']:g}x reached"
    qty = notional / price
    return (qty, notional, notional / c["leverage"], qty * D), ""


def open_risk(p, stop=None):
    """what the open (remaining) quantity loses from entry at its stop (0 if the stop is past entry)"""
    s = p["stop"] if stop is None else stop
    d = (p["entry"] - s) if p["side"] == "LONG" else (s - p["entry"])
    return max(0.0, d) * p["qty_open"]


def trail(side, stop, cs, n=10):
    """the new stop after a 4h close: long max(stop, lowest low of the last n closed candles), short the mirror."""
    last = cs[-n:]
    if not last:
        return stop
    if side == "LONG":
        return max(stop, min(k["l"] for k in last))
    return min(stop, max(k["h"] for k in last))


def liq_price(side, entry, lev=5, mmr=0.005):
    return entry * (1 - 1 / lev + mmr) if side == "LONG" else entry * (1 + 1 / lev - mmr)


def fill(side, px, slip, opening):
    """market fill: a buy pays up, a sell gets less (opening a long / closing a short is a buy)"""
    buy = (side == "LONG") == opening
    return px * (1 + slip) if buy else px * (1 - slip)


def stop_fill(side, stop, px, slip):
    """a stop fills at the worse of the stop and the price, then slippage"""
    worse = min(stop, px) if side == "LONG" else max(stop, px)
    return fill(side, worse, slip, opening=False)


def price_pnl(side, entry, exit_, qty):
    return (exit_ - entry) * qty if side == "LONG" else (entry - exit_) * qty


def funding_payment(side, qty, mark, rate):
    """what the position pays at a settlement (+ paid, - received): longs pay a positive rate, shorts a negative one"""
    pay = rate * qty * mark
    return pay if side == "LONG" else -pay


def breaker_hit(hist, eq_now, now, th=0.04):
    """hist: [[ts, equity], ...]; True when eq_now is more than th below the highest equity of the last 24 h"""
    hi = max([e for t, e in hist if t >= now - DAY] + [eq_now])
    return hi > 0 and eq_now < hi * (1 - th), hi


def ist(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%Y-%m-%d %H:%M:%S")


def hm(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%H:%M")


# ---------------- the book ----------------
class Breadth:
    def __init__(self, bot, cfg=None):
        self.b = bot
        self.c = cfg or load_cfg()
        self.dir = os.path.join(bot.cfg["data_dir"], "data", "breadth4h")
        os.makedirs(self.dir, exist_ok=True)
        self._t = {"px": 0, "fund": 0, "qv": 0, "eq": 0}
        self.qvol = {}
        self.retry_wait = 2.0                # s between retries of a stale 4h klines answer
        st = bot.state.setdefault("breadth4h", {})
        st.setdefault("pos", [])
        st.setdefault("universe", {})        # {"month": "2026-12", "symbols": [...], "built": iso}
        st.setdefault("last_close", 0)       # the 4h close (s) of the last check
        st.setdefault("last_check", None)    # for the dashboard
        st.setdefault("breaker", {})         # {"until": ts, "since": ts, "equity": x, "high": x}
        st.setdefault("eq_hist", [])         # [[ts, equity]] every 5 min, 24 h
        st.setdefault("fees_total", 0.0)
        st.setdefault("funding_total", 0.0)

    @property
    def st(self):
        return self.b.state["breadth4h"]

    def book(self):
        if BOOK not in (self.b.state.get("books") or {}):
            self.ensure_books()
        return self.b.state["books"][BOOK]

    def ensure_books(self):
        if self.b.state.get("books") is None:
            self.b.state["books"] = {}
        books = self.b.state["books"]
        if BOOK not in books:
            nb = self.b.new_book(round(self.c["start_balance"], 4))
            nb["since"] = datetime.now(IST).isoformat(timespec="seconds")
            nb["kind"] = "breadth4h"
            books[BOOK] = nb
            self.b.save_state()

    def startup_line(self):
        u = self.st.get("universe") or {}
        return (f"\n{BOOK} [PAPER]: ${self.book()['balance']:.2f}, {len(self.st['pos'])} open | top "
                f"{self.c['top_n']} by 30d volume ({u.get('month', 'not built yet')}) | 4h close beyond the 20-candle "
                f"range + EMA200 + rising ATR, when >= {self.c['gate'] * 100:.0f}% of the coins agree | risk "
                f"{self.c['risk'] * 100:.2f}%/trade, max {self.c['max_open']} | stop 1.5 ATR, half at 2.5R, 10-candle trail")

    def status_lines(self):
        bk = self.book()
        out = [f"{BOOK}: ${bk['balance']:.2f} (start ${bk['start']:.0f}), {bk['trades']} trades, {bk['wins']} won, "
               f"{len(self.st['pos'])} open"]
        lc = self.st.get("last_check") or {}
        if lc:
            out.append(f"  last check {lc.get('close_ist', '')[11:16]}: {lc.get('eligible', 0)} eligible, "
                       f"{lc.get('long_pct', 0) * 100:.0f}% long, {lc.get('short_pct', 0) * 100:.0f}% short "
                       f"(needs {self.c['gate'] * 100:.0f}%)")
        br = self.st.get("breaker") or {}
        if br.get("until", 0) > time.time():
            out.append(f"  circuit breaker: no entries until {ist(br['until'])[5:16]} IST")
        for p in self.st["pos"]:
            out.append(f"  {p['side']} {p['symbol']} @ {p['entry']:.6g} stop {p['stop']:.6g} qty {p['qty_open']:.6g}"
                       + (" (half closed)" if p.get("half") else ""))
        return out

    # ---- market data ----
    def req(self, path, params=None):
        return self.b.data.request("GET", path, params=params)

    def price(self, sym):
        return self.b.all_prices(max_age=5).get(sym)

    def load_qvol(self):
        d = self.req("/fapi/v1/ticker/24hr")
        self.qvol = {x["symbol"]: float(x.get("quoteVolume") or 0) for x in d or [] if isinstance(x, dict)}

    def candidates(self):
        """TRADING USDT perpetuals, crypto only (wild.py's exclusions)"""
        d = self.req("/fapi/v1/exchangeInfo")
        out = []
        for s in (d or {}).get("symbols", []):
            if s.get("contractType") != "PERPETUAL" or s.get("quoteAsset") != "USDT" or s.get("status") != "TRADING":
                continue
            sym, base = s["symbol"], s.get("baseAsset", "")
            if sym in wild.EXCLUDE or wild.is_stable(sym, base) or wild.is_commodity(
                    sym, base, s.get("underlyingType", "COIN"), s.get("underlyingSubType") or ()):
                continue
            out.append(sym)
        return out

    def build_universe(self, now):
        ms = month_start(now)
        syms = self.candidates()

        def one(s):
            try:
                raw = self.req("/fapi/v1/klines", {"symbol": s, "interval": "1d", "startTime": (ms - 31 * DAY) * 1000,
                                                   "endTime": ms * 1000 - 1, "limit": 35})
                return s, {int(k[0]) // 1000: float(k[7]) for k in raw or []}
            except Exception as ex:  # noqa: BLE001
                log.warning("BREADTH 1d klines %s: %s", s, ex)
                return s, {}
        with ThreadPoolExecutor(self.c["workers"]) as ex:
            days = dict(ex.map(one, syms))
        top = top_by_volume(days, ms, self.c["top_n"], self.c["uni_days"])
        self.st["universe"] = {"month": datetime.fromtimestamp(ms, timezone.utc).strftime("%Y-%m"), "symbols": top,
                               "built": datetime.fromtimestamp(now, IST).isoformat(timespec="seconds"),
                               "candidates": len(syms)}
        self.b.save_state()
        log.info("BREADTH universe %s: top %d of %d: %s", self.st["universe"]["month"], len(top), len(syms),
                 ", ".join(top))
        return top

    def klines(self, sym, expect_t):
        """closed 4h candles, the last one must open at expect_t (retried twice)"""
        for i in range(3):
            raw = self.req("/fapi/v1/klines", {"symbol": sym, "interval": "4h", "limit": self.c["klines"]})
            cs = closed(parse_klines(raw), expect_t + H4)
            if cs and cs[-1]["t"] == expect_t:
                return cs
            if i < 2:
                time.sleep(self.retry_wait)
        log.warning("BREADTH %s: last closed 4h candle is not %s", sym, ist(expect_t))
        return None

    # ---- the loop ----
    def tick(self, now):
        day = BI.summary_due(self.b.state, BOOK, now)       # 16 Dec 2026: the day's book slippage, once a day
        if day:
            self.b.tg.send(f"Day summary {day} (New York date) - " + BI.day_line(self.b.state, BOOK, day))
        if self.st["pos"] and now - self._t["px"] >= self.c["price_every_s"]:
            self._t["px"] = now
            try:
                self.check_prices(now)
            except Exception:  # noqa: BLE001
                log.exception("BREADTH price check failed")
        if self.st["pos"] and now - self._t["fund"] >= 60:
            self._t["fund"] = now
            try:
                self.funding(now)
            except Exception:  # noqa: BLE001
                log.exception("BREADTH funding failed")
        if now - self._t["eq"] >= 300:
            self._t["eq"] = now
            self.record_equity(now)
        u = self.st.get("universe") or {}
        if u.get("month") != datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m"):
            try:
                self.build_universe(now)
            except Exception:  # noqa: BLE001
                log.exception("BREADTH universe failed")
                return
        close = int(now // H4 * H4)
        if close > self.st["last_close"] and now >= close + self.c["delay_s"]:
            try:
                self.check(now, close)
            except Exception:  # noqa: BLE001
                log.exception("BREADTH check failed")
                self.st["last_close"] = close            # don't retry the same close in a loop
                self.b.save_state()

    def equity(self, prices=None):
        prices = prices or self.b.all_prices(max_age=30)
        u = 0.0
        for p in self.st["pos"]:
            px = prices.get(p["symbol"]) or p.get("last") or p["entry"]
            u += price_pnl(p["side"], p["entry"], px, p["qty_open"])
        return self.book()["balance"] + u

    def record_equity(self, now):
        h = self.st["eq_hist"]
        h.append([int(now), round(self.equity(), 4)])
        self.st["eq_hist"] = [x for x in h if x[0] >= now - DAY - 600]

    def check(self, now, close):
        """after a 4h close: 1) trail, 2) breaker, 3) signals, gate, entries"""
        late = now - close
        expect = close - H4
        uni = list((self.st.get("universe") or {}).get("symbols") or [])
        held = {p["symbol"] for p in self.st["pos"]}
        try:
            self.load_qvol()
        except Exception as ex:  # noqa: BLE001
            log.warning("BREADTH 24h volume: %s", ex)
        want = sorted(set(uni) | held)
        with ThreadPoolExecutor(self.c["workers"]) as ex:
            got = dict(zip(want, ex.map(lambda s: self.safe_klines(s, expect), want)))
        self.st["last_close"] = close
        # 1) trail
        prices = self.b.all_prices(max_age=30)
        for p in list(self.st["pos"]):
            cs = got.get(p["symbol"])
            if not cs:
                continue
            new = trail(p["side"], p["stop"], cs, self.c["trail_n"])
            if new != p["stop"]:
                log.info("BREADTH %s %s stop %.6g -> %.6g", p["side"], p["symbol"], p["stop"], new)
                p["stop"] = new
            px = prices.get(p["symbol"]) or cs[-1]["c"]
            if (p["side"] == "LONG" and px <= p["stop"]) or (p["side"] == "SHORT" and px >= p["stop"]):
                self.close(p, now, "TRAILING STOP" if p["stop"] != p["orig_stop"] else "STOP",
                           stop_fill(p["side"], p["stop"], px, self.c["slip"]), px)
        # 2) breaker
        eq = self.equity()
        br = self.st["breaker"]
        hit, hi = breaker_hit(self.st["eq_hist"], eq, now, self.c["breaker"])
        if hit and br.get("until", 0) <= now:
            self.st["breaker"] = br = {"since": now, "until": now + self.c["breaker_s"], "equity": round(eq, 4),
                                       "high": round(hi, 4)}
            self.b.tg.send(f"{BOOK} [PAPER]: circuit breaker - equity ${eq:,.2f} is more than "
                           f"{self.c['breaker'] * 100:.0f}% below its 24h high ${hi:,.2f}. No new entries until "
                           f"{ist(br['until'])[5:16]} IST; open trades keep their exits.")
            self.b.event("BREADTH_BREAKER", book=BOOK, equity=round(eq, 4), high=round(hi, 4))
        breaker_on = br.get("until", 0) > now
        # 3) signals
        sigs, elig = [], 0
        for s in uni:
            cs = got.get(s)
            if not cs or len(cs) < self.c["min_candles"] or self.qvol.get(s, 0) < self.c["min_qvol"]:
                continue
            elig += 1
            side, info = signal(cs, self.c)
            if side:
                sigs.append({"symbol": s, "side": side, "qvol": self.qvol.get(s, 0), **info})
        nl = sum(x["side"] == "LONG" for x in sigs)
        ns = sum(x["side"] == "SHORT" for x in sigs)
        g = gate(nl, ns, elig, self.c["gate"])
        ok = [x for x in sigs if g[x["side"]]]
        taken, reasons = [], {}
        if ok and late > self.c["late_s"]:
            reasons = {x["symbol"]: f"check {late / 60:.0f} min late" for x in ok}
        elif ok and breaker_on:
            reasons = {x["symbol"]: "circuit breaker" for x in ok}
        elif ok:
            taken, reasons = self.enter_all(ok, now, close)
        for x in sigs:
            if x["symbol"] not in reasons:
                reasons[x["symbol"]] = (f"gate not passed ({(g['long_pct'] if x['side'] == 'LONG' else g['short_pct']) * 100:.0f}%"
                                        f" < {self.c['gate'] * 100:.0f}%)")
        for x in sigs:
            self.log_signal(now, close, x, x["symbol"] in taken, reasons.get(x["symbol"], ""))
        note = (f"last check {hm(close)}: {g['long_pct'] * 100:.0f}% long, {g['short_pct'] * 100:.0f}% short, "
                f"needs {self.c['gate'] * 100:.0f}%")
        self.st["last_check"] = {"time": datetime.fromtimestamp(now, IST).isoformat(timespec="seconds"),
                                 "close_ist": datetime.fromtimestamp(close, IST).isoformat(timespec="seconds"),
                                 "eligible": elig, "long": nl, "short": ns, "long_pct": round(g["long_pct"], 4),
                                 "short_pct": round(g["short_pct"], 4), "gate": [k for k in ("LONG", "SHORT") if g[k]],
                                 "late_s": int(late), "breaker": breaker_on, "entries": taken, "note": note}
        self.log_check(now, close, late, elig, nl, ns, g, breaker_on, taken, note)
        if g["LONG"] or g["SHORT"]:
            dirs = " and ".join(k for k in ("LONG", "SHORT") if g[k])
            self.b.tg.send(f"{BOOK} [PAPER]: gate passed {dirs} at the {hm(close)} IST close - "
                           f"{nl} long ({g['long_pct'] * 100:.0f}%) / {ns} short ({g['short_pct'] * 100:.0f}%) of "
                           f"{elig} coins. Entries: {', '.join(taken) or 'none'}"
                           + (f" ({next(iter(reasons.values()))})" if not taken and reasons else ""))
        log.info("BREADTH %s close: %d eligible, %d long (%.0f%%), %d short (%.0f%%), gate %s, breaker %s, late %ds, "
                 "entries %s", hm(close), elig, nl, g["long_pct"] * 100, ns, g["short_pct"] * 100,
                 self.st["last_check"]["gate"] or "no", breaker_on, late, taken or "none")
        self.b.save_state()

    def safe_klines(self, s, expect):
        try:
            return self.klines(s, expect)
        except Exception as ex:  # noqa: BLE001
            log.warning("BREADTH 4h klines %s: %s", s, ex)
            return None

    def enter_all(self, ok, now, close):
        held = {p["symbol"] for p in self.st["pos"]}
        new = sorted([x for x in ok if x["symbol"] not in held], key=lambda x: (-x["qvol"], x["symbol"]))
        reasons = {x["symbol"]: "already held" for x in ok if x["symbol"] in held}
        free = self.c["max_open"] - len(self.st["pos"])
        n = min(free, len(new))
        prices = self.b.all_prices(max_age=5)
        eq = self.equity(prices)
        orisk = sum(open_risk(p) for p in self.st["pos"])
        onot = sum(p["qty_open"] * (prices.get(p["symbol"]) or p["entry"]) for p in self.st["pos"])
        taken = []
        for x in new:
            if len(taken) >= n:
                reasons[x["symbol"]] = f"no free slot (max {self.c['max_open']})"
                continue
            px = prices.get(x["symbol"]) or self.price(x["symbol"])
            if not px:
                reasons[x["symbol"]] = "no live price"
                continue
            D = self.c["stop_atr"] * x["atr"]
            if D >= self.c["max_stop"] * px:
                reasons[x["symbol"]] = f"stop {D / px * 100:.1f}% of the price >= {self.c['max_stop'] * 100:.0f}%"
                log.info("BREADTH skip %s %s: %s", x["side"], x["symbol"], reasons[x["symbol"]])
                continue
            entry = fill(x["side"], px, self.c["slip"], opening=True)
            res, why = sizing(eq, entry, D, n, orisk, onot, self.c)
            if res is None:
                reasons[x["symbol"]] = why
                continue
            bside = "buy" if x["side"] == "LONG" else "sell"
            imp = BI.book_impact(self.req, x["symbol"], bside, res[1])
            assumed = entry
            entry, imp_in = BI.choose(bside, entry, imp)
            if entry != assumed:                                 # the book's price: size again on it
                res, why = sizing(eq, entry, D, n, orisk, onot, self.c)
                if res is None:
                    reasons[x["symbol"]] = why
                    continue
            qty, notional, margin, risk = res
            self.log_fill(now, x["symbol"], x["side"], "entry", "", notional, assumed, entry, imp_in)
            self.open(x, now, close, entry, px, qty, notional, margin, risk, D, eq, imp_in)
            onot += notional
            taken.append(x["symbol"])
            reasons[x["symbol"]] = "taken"
        return taken, reasons

    def open(self, x, now, close, entry, px, qty, notional, margin, risk, D, eq, imp_in=None):
        side, sym = x["side"], x["symbol"]
        stop = entry - D if side == "LONG" else entry + D
        p = {"symbol": sym, "side": side, "signal_close": close, "entry_ts": now, "entry": entry, "ref": px,
             "last": px, "qty": qty, "qty_open": qty, "notional": notional, "margin": margin, "risk": risk, "D": D,
             "stop": stop, "orig_stop": stop, "liq": liq_price(side, entry, self.c["leverage"], self.c["mmr"]),
             "half": False, "half_at": entry + self.c["half_at"] * D if side == "LONG" else entry - self.c["half_at"] * D,
             "realised": 0.0, "fees": qty * entry * self.c["taker_fee"], "funding": 0.0, "nft": 0, "best_r": 0.0,
             "atr": x["atr"], "qvol": x["qvol"], "equity_at_entry": eq, "imp_in": imp_in, "imp_half": None,
             "setup": (f"4h close {x['close']:.6g} {'>' if side == 'LONG' else '<'} 20-candle "
                       f"{'high' if side == 'LONG' else 'low'} {(x['hh'] if side == 'LONG' else x['ll']):.6g}, EMA200 "
                       f"{x['ema']:.6g}, ATR {x['atr']:.6g} > SMA50 {x['atr_sma']:.6g}")}
        self.st["pos"].append(p)
        self.b.save_state()
        self.b.event("BREADTH_ENTRY", book=BOOK, symbol=sym, side=side.lower(), entry=round(entry, 10),
                     stop=round(stop, 10), qty=round(qty, 8), notional=round(notional, 2), risk=round(risk, 4))
        self.b.tg.send(f"{BOOK} [PAPER] {side} {sym}\n"
                       f"Entry {entry:.6g} | stop {stop:.6g} (1.5 ATR, {D / entry * 100:.2f}%) | half at {p['half_at']:.6g}\n"
                       f"Size ${notional:,.0f} (margin ${margin:,.0f} at {self.c['leverage']:g}x) | risk ${risk:,.2f} "
                       f"({risk / eq * 100:.2f}% of ${eq:,.0f})\n{BI.line(imp_in)}\nClose by hand: /bbclose {sym}")
        log.info("BREADTH ENTRY %s %s @ %.6g qty %.6g notional %.2f stop %.6g", side, sym, entry, qty, notional, stop)

    def check_prices(self, now):
        prices = self.b.all_prices(max_age=5)
        for p in list(self.st["pos"]):
            px = prices.get(p["symbol"])
            if not px:
                continue
            p["last"] = px
            long_ = p["side"] == "LONG"
            r = price_pnl(p["side"], p["entry"], px, 1) / p["D"] if p["D"] else 0
            p["best_r"] = round(max(p.get("best_r", 0.0), r), 3)
            if (long_ and px <= p["liq"]) or (not long_ and px >= p["liq"]):
                self.close(p, now, "LIQUIDATED", p["liq"], px)
            elif (long_ and px <= p["stop"]) or (not long_ and px >= p["stop"]):
                self.close(p, now, "TRAILING STOP" if p["stop"] != p["orig_stop"] else "STOP",
                           stop_fill(p["side"], p["stop"], px, self.c["slip"]), px)
            elif not p["half"] and ((long_ and px >= p["half_at"]) or (not long_ and px <= p["half_at"])):
                self.partial(p, now, px)
        self.b.save_state()

    def partial(self, p, now, px):
        q = p["qty"] / 2
        assumed = fill(p["side"], px, self.c["slip"], opening=False)
        bside = "sell" if p["side"] == "LONG" else "buy"
        ex, imp = BI.choose(bside, assumed, BI.book_impact(self.req, p["symbol"], bside, q * px))
        p["imp_half"] = imp
        self.log_fill(now, p["symbol"], p["side"], "half", "HALF AT 2.5R", q * px, assumed, ex, imp)
        gross = price_pnl(p["side"], p["entry"], ex, q)
        fee = q * ex * self.c["taker_fee"]
        p["qty_open"] -= q
        p["half"] = True
        p["half_time"] = now
        p["half_price"] = ex
        p["realised"] += gross - fee
        p["fees"] += fee
        bk = self.book()
        bk["balance"] = round(bk["balance"] + gross - fee, 8)
        self.st["fees_total"] = round(self.st["fees_total"] + fee, 8)
        self.b.event("BREADTH_PARTIAL", book=BOOK, symbol=p["symbol"], side=p["side"].lower(), exit_price=round(ex, 10),
                     qty=round(q, 8), net_pnl_usd=round(gross - fee, 4), reason="HALF AT 2.5R")
        self.b.tg.send(f"{BOOK} [PAPER] HALF EXIT {p['side']} {p['symbol']} at +2.5R\n"
                       f"{'Sold' if p['side'] == 'LONG' else 'Bought back'} half @ {ex:.6g} (entry {p['entry']:.6g}) | ${gross - fee:+,.2f} | "
                       f"stop stays {p['stop']:.6g}\n{BI.line(imp)}")
        log.info("BREADTH HALF %s %s @ %.6g +%.4f", p["side"], p["symbol"], ex, gross - fee)
        self.b.save_state()

    def funding(self, now):
        """the real funding at each settlement while open (paid or received), in the balance and the trade"""
        for p in self.st["pos"]:
            if not p.get("nft"):
                try:
                    d = self.req("/fapi/v1/premiumIndex", {"symbol": p["symbol"]})
                    p["nft"] = int(d.get("nextFundingTime") or 0)
                except Exception as ex:  # noqa: BLE001
                    log.warning("BREADTH premiumIndex %s: %s", p["symbol"], ex)
                continue
            if now * 1000 < p["nft"] + 30_000:
                continue
            try:
                d = self.req("/fapi/v1/fundingRate", {"symbol": p["symbol"], "startTime": p["nft"] - 60_000, "limit": 1})
            except Exception as ex:  # noqa: BLE001
                log.warning("BREADTH fundingRate %s: %s", p["symbol"], ex)
                continue
            if not d or abs(int(d[0]["fundingTime"]) - p["nft"]) > 60_000:
                if now * 1000 > p["nft"] + 15 * 60_000:      # never published: skip this settlement
                    log.warning("BREADTH %s: no funding rate for %s", p["symbol"], ist(p["nft"] / 1000))
                    p["nft"] = 0
                continue
            rate = float(d[0]["fundingRate"])
            mark = float(d[0].get("markPrice") or 0) or p.get("last") or p["entry"]
            pay = funding_payment(p["side"], p["qty_open"], mark, rate)
            p["funding"] += pay
            self.st["funding_total"] = round(self.st["funding_total"] + pay, 8)
            self.book()["balance"] = round(self.book()["balance"] - pay, 8)
            log.info("BREADTH funding %s %s rate %.5f%% %s $%.4f", p["side"], p["symbol"], rate * 100,
                     "paid" if pay >= 0 else "received", abs(pay))
            p["nft"] = 0                                         # read the next one on the next pass
        self.b.save_state()

    def close(self, p, now, reason, exit_px, px=None):
        if p not in self.st["pos"]:
            return None
        q = p["qty_open"]
        imp_out = None
        if reason == "LIQUIDATED":
            gross = -(q * p["entry"] / self.c["leverage"])       # the remaining margin is lost
            fee = 0.0
        else:
            bside = "sell" if p["side"] == "LONG" else "buy"
            ref = px or p.get("last") or exit_px
            assumed = exit_px
            exit_px, imp_out = BI.choose(bside, exit_px, BI.book_impact(self.req, p["symbol"], bside, q * ref),
                                         stop=p["stop"] if "STOP" in reason else None)
            self.log_fill(now, p["symbol"], p["side"], "exit", reason, q * ref, assumed, exit_px, imp_out)
            gross = price_pnl(p["side"], p["entry"], exit_px, q)
            fee = q * exit_px * self.c["taker_fee"]
        entry_fee = p["qty"] * p["entry"] * self.c["taker_fee"]
        bk = self.book()
        self.st["pos"].remove(p)
        bk["balance"] = round(bk["balance"] + gross - fee - entry_fee, 8)   # the half exit and funding are already in
        p["fees"] += fee
        net = p["realised"] + gross - fee - entry_fee - p["funding"]
        bk["trades"] = bk.get("trades", 0) + 1
        bk["wins"] = bk.get("wins", 0) + (1 if net > 0 else 0)
        self.st["fees_total"] = round(self.st["fees_total"] + fee + entry_fee, 8)
        pct = net / p["margin"] * 100 if p["margin"] else 0.0
        p["imp_out"] = imp_out
        self.trades_csv(p, now, reason, exit_px, net + p["fees"] + p["funding"], p["fees"], net, bk["balance"], pct)
        self.b.event("BREADTH_EXIT", book=BOOK, symbol=p["symbol"], side=p["side"].lower(), reason=reason,
                     exit_price=round(exit_px, 10), entry=round(p["entry"], 10), net_pnl_usd=round(net, 4),
                     fees=round(p["fees"], 6), funding=round(p["funding"], 6), half_closed=p["half"],
                     balance=round(bk["balance"], 4))
        self.b.tg.send(f"{BOOK} [PAPER] EXIT {p['side']} {p['symbol']} ({reason})\n"
                       f"Entry {p['entry']:.6g} -> exit {exit_px:.6g}" + (" (half closed earlier)" if p["half"] else "")
                       + f"\nP&L ${net:+,.2f} ({pct:+.2f}% of margin; fees ${p['fees']:.2f}, funding "
                       f"${-p['funding']:+.4f})\nBalance ${bk['balance']:,.2f}"
                       + ("" if reason == "LIQUIDATED" else f"\n{BI.line(imp_out)}"))
        log.info("BREADTH EXIT %s %s (%s) @ %.6g net %.4f balance %.2f", p["side"], p["symbol"], reason, exit_px, net,
                 bk["balance"])
        self.b.save_state()
        return net

    # ---- logs ----
    def _append(self, name, cols, row):
        path = os.path.join(self.dir, name)
        new = not os.path.exists(path)
        with open(path, "a", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=cols)
            if new:
                w.writeheader()
            w.writerow(row)

    def log_fill(self, now, sym, side, kind, reason, notional, assumed, price, imp):
        """one row per paper fill with its order-book impact (data/breadth4h/fills.csv) + the day stats"""
        BI.record(self.b.state, BOOK, imp, now)
        self._append("fills.csv", FILL_COLS, {
            "time_ist": ist(now), "symbol": sym, "side": side, "fill": kind, "reason": reason,
            "notional": f"{notional:.2f}", "assumed_price": f"{assumed:.8g}", "fill_price": f"{price:.8g}",
            **BI.cols("", imp)})

    def log_check(self, now, close, late, elig, nl, ns, g, breaker_on, taken, note):
        self._append("checks.csv", CHECK_COLS, {
            "check_time_ist": ist(now), "candle_close_ist": ist(close), "late_s": int(late), "eligible": elig,
            "long": nl, "long_pct": f"{g['long_pct'] * 100:.2f}", "short": ns, "short_pct": f"{g['short_pct'] * 100:.2f}",
            "gate": "+".join(k for k in ("LONG", "SHORT") if g[k]) or "no", "breaker": "on" if breaker_on else "",
            "entries": " ".join(taken), "note": note})

    def log_signal(self, now, close, x, taken, reason):
        self._append("signals.csv", SIGNAL_COLS, {
            "check_time_ist": ist(now), "candle_close_ist": ist(close), "symbol": x["symbol"], "side": x["side"],
            "close": f"{x['close']:.8g}", "prev20_extreme": f"{(x['hh'] if x['side'] == 'LONG' else x['ll']):.8g}",
            "ema200": f"{x['ema']:.8g}", "atr14": f"{x['atr']:.8g}", "atr_sma50": f"{x['atr_sma']:.8g}",
            "qvol_24h": f"{x['qvol']:.0f}", "taken": "yes" if taken else "no", "reason": reason})

    def trades_csv(self, p, now, reason, exit_px, gross, fees, net, balance, pct):
        """one row in the bot's trades.csv (its existing header; synced to trading-lab delta2_logs)"""
        path = self.b.trades_file
        try:
            with open(path, newline="") as fh:
                head = next(csv.reader(fh), [])
        except FileNotFoundError:
            head = []
        if not head:
            return
        fmt = lambda v: f"{v:.8g}"  # noqa: E731
        half = (f" | half {p['qty'] / 2:.8g} @ {p['half_price']:.8g} at {ist(p['half_time'])} IST" if p["half"] else "")
        vals = {"open_time_ist": datetime.fromtimestamp(p["entry_ts"], IST).strftime("%Y-%m-%d %H:%M IST"),
                "close_time_ist": datetime.fromtimestamp(now, IST).strftime("%Y-%m-%d %H:%M IST"), "mode": "PAPER",
                "symbol": p["symbol"], "side": p["side"], "contracts": f"{p['qty']:.8g}", "entry": fmt(p["entry"]),
                "stop_loss": fmt(p["orig_stop"]), "take_profit": "trail", "exit_price": fmt(exit_px),
                "exit_reason": reason, "gross_pnl_usd": round(gross, 4), "est_fees_usd": round(fees, 4),
                "net_pnl_usd": round(net, 4), "net_pnl_inr": round(self.b.inr(net), 2), "exit_estimated": True,
                "strategy": BOOK, "book_balance_usd": round(balance, 4), "pnl_pct_margin": round(pct, 3),
                "strategy_name": BOOK,
                "setup": (f"{p['setup']} | close {ist(p['signal_close'])} IST | notional ${p['notional']:,.2f}, margin "
                          f"${p['margin']:,.2f}, risk ${p['risk']:,.2f} | final stop {p['stop']:.8g}{half} | fees "
                          f"${p['fees']:.4f} | funding paid ${p['funding']:+.4f} | book impact entry: "
                          f"{BI.text(p.get('imp_in'))}" + (f"; half: {BI.text(p.get('imp_half'))}" if p["half"] else "")
                          + f"; exit: {BI.text(p.get('imp_out')) or 'none (liquidated)'}")}
        with open(path, "a", newline="") as fh:
            csv.writer(fh).writerow([vals.get(k, "") for k in head])

    # ---- commands ----
    def command(self, text):
        parts = text.split()
        if parts[0].lower().split("@")[0] == "/bb":
            return "\n".join(self.status_lines())
        if len(parts) < 2:
            return "Usage: /bbclose SYMBOL (e.g. /bbclose SOLUSDT) or /bbclose all"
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
            net = self.close(p, now, "MANUAL CLOSE", fill(p["side"], px, self.c["slip"], opening=False), px)
            out.append(f"{p['symbol']} closed (paper), P&L ${net:+,.2f}")
        return "\n".join(out)

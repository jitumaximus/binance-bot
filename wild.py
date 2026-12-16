"""
WILD SHORT NEUTRAL (11 Dec 2026): one $1,000 PAPER book, market-neutral. PAPER ONLY (refuses live, like rsi1h.py);
started by bot.py when WILD_ENABLED=1 (default) in paper mode on EXCHANGE=binance. Its own balance, separate from
the other books; no stops, no targets, one rebalance a day.

Rules (backtested in trading-lab, 24 May - 19 Nov 2026):
- Rebalance at 00:01 UTC every day on CLOSED daily (UTC) candles; also once right after the first start.
- Universe: USDT-M perpetuals in TRADING status, no delisting date, minus stablecoins / USD-pegged tokens, BTCDOM and
  (12 Dec 2026) gold / commodity / stock / index contracts and coins with abnormal funding (|rate x 8 / interval h|
  above 0.10%, either sign; checked at each rebalance only, a held coin that turns abnormal is closed then);
  ranked by the average daily quote volume of the 7 closed days BEFORE the latest closed day; top 150; a coin needs
  at least 15 closed daily candles.
- Signal: standard deviation (sample, ddof 1) of the last 14 daily close-to-close returns, latest closed day
  included. WILD = the 30 highest.
- Targets (E = balance + unrealised P&L at rebalance time): every universe coin (WILD included) long
  2.8125 x E / 150 (1.875% of E), every WILD coin also short 2.8125 x E / 30 (9.375%), netted per coin: a WILD
  coin = short 7.5% of E; long = short = 2.25 x E after netting, gross 4.5 x E (11 Dec 2026 fix: legs of
  2.25 x E each had netted to 3.6x).
- An adjustment below $5 or below 10% of the coin's target notional is skipped; a coin that left is always closed.
- Paper execution with order-book logic: post-only limit at our best price (buy at the best bid, sell at the best
  ask), filled when the last trade price goes through it; repriced to the new best price every 30 s; after 10 min
  the rest is filled by walking the live order book (top 20 levels). An order bigger than 10% of the depth within
  0.2% of mid is released in chunks over the 10 minutes. Fees: maker 0.02% x 1.18, taker 0.05% x 1.18.
- Funding: Binance's real funding rates at each funding time on every paper position (shorts receive when the rate
  is positive). Unrealised P&L on the Binance mark price. Cross margin, 10x (margin use only).
- Safety: equity 30% below its peak -> Telegram alert; 50% -> everything closed at market, book paused until
  /wildresume. A coin with a delisting date or not TRADING -> closed at once. Fewer than 100 coins with a valid
  volatility -> that day's rebalance is skipped, with an alert.
Logs in data/wild/: decisions.csv, orders.csv, positions.csv, daily.csv, funding.csv. State: state.json "wild".
"""
import csv
import logging
import math
import os
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo

log = logging.getLogger("bot")
IST = ZoneInfo("Asia/Kolkata")
BOOK = "WILD SHORT NEUTRAL"
BOOKS = (BOOK,)
STABLES = {"USDT", "USDC", "FDUSD", "TUSD", "USDP", "DAI", "USDE", "USDS", "PYUSD", "USD1", "BUSD", "USDD", "SUSD",
           "GUSD", "LUSD", "FRAX", "RLUSD", "USDX", "USDB", "EURC", "EUR", "AEUR"}
EXCLUDE = {"BTCDOMUSDT"}
# 12 Dec 2026: gold / commodity tokens. Binance lists stock and commodity perps as TRADIFI_PERPETUAL (underlying
# EQUITY / COMMODITY, sub-type TradFi), which load_info() already leaves out; gold tokens are plain PERPETUAL "COIN"
# contracts (sub-type RWA), so they are named here. Index perps (BTCDOM, ALL) are left out by underlying type INDEX.
COMMODITY_TOKENS = {"PAXG", "XAUT", "XAUM", "KAU", "KAG", "DGX", "PMGT", "XAU", "XAG", "XPT", "XPD"}
NON_CRYPTO_TYPES = {"COMMODITY", "EQUITY", "INDEX", "STOCK", "ETF", "FOREX"}
DEFAULT_DELIVERY_MS = 4_000_000_000_000           # perpetuals carry 4133404800000 (2100); a real date = delisting
DECISION_COLS = ["time_utc", "time_ist", "equity", "universe", "wild_rank", "symbol", "vol_14d", "avg_qvol_7d",
                 "target_usd", "before_usd", "action", "order_qty", "after_usd", "avg_fill", "fees", "funding_8h_pct"]
ORDER_COLS = ["time_ist", "symbol", "side", "qty", "intended_price", "avg_fill", "maker_share", "slippage_pct",
              "fees", "chunks", "reason", "notional"]
POS_COLS = ["time_ist", "symbol", "qty", "avg_entry", "mark", "notional", "upnl", "wild"]
DAILY_COLS = ["day_utc", "equity_start", "equity_end", "pnl", "pnl_pct", "price_pnl", "fees", "funding",
              "gross", "net", "longs", "shorts"]
FUND_COLS = ["funding_time_ist", "symbol", "rate", "mark", "qty", "notional", "payment"]


def load_cfg(env=None):
    e = os.environ if env is None else env

    def f(k, d):
        try:
            return float(e.get(k, d))
        except (TypeError, ValueError):
            return float(d)
    return dict(
        enabled=str(e.get("WILD_ENABLED", "1")).strip().lower() in ("1", "true", "yes", "on"),
        # 16 Dec 2026: RETIRED (3-year backtest, trading-lab scripts/wild_3yr.py: -54% at 1x, no edge). On the next
        # tick everything is closed at market ("MANUAL CLOSE (retire)"), then the book stays idle: no rebalance, no
        # funding, no Telegram. History kept (data/wild/*.csv, state.json wild + wild.retired).
        retired=str(e.get("WILD_RETIRED", "1")).strip().lower() in ("1", "true", "yes", "on"),
        start_balance=f("WILD_START_BALANCE", 1000), top_n=int(f("WILD_TOP_N", 150)), n_wild=int(f("WILD_N", 30)),
        gross=f("WILD_GROSS_X", 4.5), min_days=int(f("WILD_MIN_DAYS", 15)), vol_days=int(f("WILD_VOL_DAYS", 14)),
        rank_days=int(f("WILD_RANK_DAYS", 7)), min_valid=int(f("WILD_MIN_VALID", 100)),
        skip_usd=f("WILD_SKIP_USD", 5), skip_frac=f("WILD_SKIP_FRAC", 0.10), leverage=f("WILD_LEVERAGE", 10),
        maker_fee=f("WILD_MAKER_FEE", 0.0002) * 1.18, taker_fee=f("WILD_TAKER_FEE", 0.0005) * 1.18,
        reprice_sec=f("WILD_REPRICE_SEC", 30), work_sec=f("WILD_WORK_SEC", 600),
        chunk_frac=f("WILD_CHUNK_FRAC", 0.10), depth_band=f("WILD_DEPTH_BAND", 0.002),
        dd_alert=f("WILD_DD_ALERT", 0.30), dd_kill=f("WILD_DD_KILL", 0.50),
        rebalance_minute=int(f("WILD_REBALANCE_MIN_UTC", 1)), fetch_workers=int(f("WILD_FETCH_WORKERS", 4)),
        max_funding_8h=f("WILD_MAX_FUNDING_8H_PCT", 0.10) / 100.0)


# ---------------- pure rules (unit-tested) ----------------
def is_stable(sym, base=None):
    b = (base or (sym[:-4] if sym.endswith("USDT") else sym)).upper()
    return b in STABLES or b.startswith("USD") or b.endswith("USD")


def is_commodity(sym, base="", utype="COIN", subtypes=()):
    """gold / commodity / stock / index contracts: by underlying type, the TradFi sub-type, or a gold-token name"""
    b = (base or (sym[:-4] if sym.endswith("USDT") else sym)).upper()
    return (str(utype or "COIN").upper() in NON_CRYPTO_TYPES or "TradFi" in (subtypes or ())
            or b in COMMODITY_TOKENS)


def funding_8h(rate, interval_h=8):
    """a funding rate as its 8-hour equivalent: an hourly coin's rate x 8, a 4-hour coin's x 2"""
    return float(rate) * 8.0 / float(interval_h or 8)


def abnormal_funding(rates, intervals, limit=0.001):
    """{symbol: 8h-equivalent rate} of the coins whose |8h-equivalent| is above limit (0.10%), either sign"""
    out = {}
    for s, r in rates.items():
        if r is None:
            continue
        x = funding_8h(r, intervals.get(s, 8))
        if abs(x) > limit:
            out[s] = x
    return out


def looks_pegged(closes):
    """USD-pegged by behaviour: every one of the last 14 closes within 2% of 1.0"""
    c = closes[-14:]
    return len(c) >= 5 and all(0.98 <= x <= 1.02 for x in c)


def closed_days(klines, now_ms):
    """daily klines ([open_ms, o, h, l, c, v, close_ms, quote_vol, ...]) whose day has ended"""
    return [k for k in klines if int(k[6]) < now_ms]


def vol_of(closes, n=14):
    """sample standard deviation of the last n close-to-close returns (needs n + 1 closes)"""
    if len(closes) < n + 1:
        return None
    c = closes[-(n + 1):]
    r = [c[i] / c[i - 1] - 1 for i in range(1, len(c)) if c[i - 1] > 0]
    return statistics.stdev(r) if len(r) == n else None


def rank_universe(days, top_n=150, min_days=15, rank_days=7, vol_days=14):
    """days: {symbol: closed daily klines, oldest first}. Returns [(symbol, avg quote vol, vol_14d)] for the top_n
    coins by the average quote volume of the rank_days closed days BEFORE the latest one."""
    rows = []
    for s, k in days.items():
        if len(k) < min_days:
            continue
        prev = k[-(rank_days + 1):-1]
        if len(prev) < rank_days:
            continue
        qv = sum(float(x[7]) for x in prev) / rank_days
        closes = [float(x[4]) for x in k]
        if looks_pegged(closes):
            continue
        rows.append((s, qv, vol_of(closes, vol_days)))
    rows.sort(key=lambda r: -r[1])
    return rows[:top_n]


def leg_x(n_uni, n_wild, gross=4.5):
    """each leg's size (x E) before netting so that, after netting, long total = short total = gross / 2 x E.
    Every universe coin is long L/n_uni and every WILD coin also short L/n_wild; the n_wild WILD coins' longs
    cancel L x n_wild/n_uni of each side, so L = gross / 2 / (1 - n_wild / n_uni): 2.8125 for 4.5x, 150 and 30.
    (11 Dec 2026: the first version used L = gross / 2, which netted to 3.6x.)"""
    if not n_uni:
        return 0.0
    keep = 1 - n_wild / n_uni if n_wild else 1.0
    return gross / 2 / keep if keep > 0 else 0.0


def targets(equity, universe, wild, gross=4.5):
    """{symbol: target net notional in USD (+ long, - short)}: every universe coin long L x E / n_uni, every WILD
    coin also short L x E / n_wild (L = leg_x), netted per coin. With 150 / 30 and 4.5x: +1.875% of E per coin,
    a WILD coin -7.5% of E; long = short = 2.25 x E after netting, gross 4.5 x E."""
    t = {s: 0.0 for s in universe}
    wild_in = [s for s in wild if s in t]
    L = leg_x(len(universe), len(wild_in), gross)
    if universe:
        each_long = L * equity / len(universe)
        for s in universe:
            t[s] += each_long
    if wild_in:
        each_short = L * equity / len(wild_in)
        for s in wild_in:
            t[s] -= each_short
    return t


def plan_orders(tgt, cur, prices, skip_usd=5.0, skip_frac=0.10):
    """tgt: {sym: target USD}; cur: {sym: current qty}; prices: {sym: price}. Returns [(sym, qty delta, reason)]:
    a coin no longer in tgt is always closed; others are resized unless the change is below skip_usd or below
    skip_frac of the target notional."""
    out = []
    for s in sorted(set(tgt) | set(cur)):
        q0 = cur.get(s, 0.0)
        px = prices.get(s)
        if not px:
            continue
        if s not in tgt or tgt[s] == 0:
            if q0:
                out.append((s, -q0, "close"))
            continue
        dq = tgt[s] / px - q0
        usd = abs(dq) * px
        if usd < skip_usd or usd < skip_frac * abs(tgt[s]):
            out.append((s, 0.0, "skip"))
            continue
        out.append((s, dq, "open" if not q0 else ("flip" if q0 * tgt[s] < 0 else "resize")))
    return out


def walk_book(levels, qty):
    """taker fill of qty against levels [(price, qty)] best first: (average price, qty filled from the book).
    Anything beyond the levels fills at the last level's price."""
    left, cost = qty, 0.0
    for p, q in levels:
        take = min(left, q)
        cost += take * p
        left -= take
        if left <= 1e-15:
            break
    if left > 1e-15 and levels:
        cost += left * levels[-1][0]
    return (cost / qty if qty else 0.0), qty - max(left, 0.0)


def depth_near(bids, asks, band=0.002):
    """(bid qty, ask qty) within band of mid"""
    if not bids or not asks:
        return 0.0, 0.0
    mid = (bids[0][0] + asks[0][0]) / 2
    return (sum(q for p, q in bids if p >= mid * (1 - band)), sum(q for p, q in asks if p <= mid * (1 + band)))


def n_chunks(qty, depth_qty, frac=0.10, max_chunks=20):
    """an order bigger than frac of the depth is released in chunks (at most max_chunks)"""
    if depth_qty <= 0:
        return max_chunks
    return max(1, min(max_chunks, math.ceil(abs(qty) / (frac * depth_qty))))


def apply_fill(pos, qty, price):
    """pos {qty, avg}; qty signed. Returns realised P&L of the part that reduces the position."""
    q0, a0 = pos.get("qty", 0.0), pos.get("avg", 0.0)
    real = 0.0
    if q0 == 0 or q0 * qty > 0:
        n = q0 + qty
        pos["avg"] = (q0 * a0 + qty * price) / n if n else 0.0
        pos["qty"] = n
        return 0.0
    close = min(abs(qty), abs(q0))
    real = close * (price - a0) * (1 if q0 > 0 else -1)
    n = q0 + qty
    if abs(n) < 1e-12:
        pos["qty"], pos["avg"] = 0.0, 0.0
    elif n * q0 > 0:
        pos["qty"] = n
    else:                                   # flipped: the rest opens at the fill price
        pos["qty"], pos["avg"] = n, price
    return real


def funding_payment(qty, mark, rate):
    """USD received (+) or paid (-): a long pays qty x mark x rate when the rate is positive, a short receives"""
    return -qty * mark * rate


def round_step(q, step):
    if not step:
        return q
    return math.floor(abs(q) / step + 1e-9) * step * (1 if q >= 0 else -1)


def day_key(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")


def ist(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%Y-%m-%d %H:%M:%S")


# ---------------- the book ----------------
class Wild:
    def __init__(self, bot, cfg=None):
        self.b = bot
        self.c = cfg or load_cfg()
        self.dir = os.path.join(bot.cfg["data_dir"], "data", "wild")
        os.makedirs(self.dir, exist_ok=True)
        self.lock = threading.Lock()
        self.job = None                      # rebalance plan being built in a worker thread
        self.meta = {}                       # symbol -> {step, tick, status, delivery}
        self._t = {"marks": 0, "funding": 0, "info": 0, "fills": 0, "reprice": 0}
        self.marks = {}
        self._retry_after = 0
        st = bot.state.setdefault("wild", {})
        st.setdefault("pos", {})             # symbol -> {qty, avg, since}
        st.setdefault("orders", [])
        st.setdefault("paused", False)
        st.setdefault("peak", None)
        st.setdefault("dd_alerted", False)
        st.setdefault("last_rebalance", None)
        st.setdefault("fees_total", 0.0)
        st.setdefault("funding_total", 0.0)
        st.setdefault("funding_ts", 0)
        st.setdefault("funding_seen", {})       # "SYMBOL|fundingTime" applied in the last 2 days
        st.setdefault("day", None)
        st.setdefault("wild", [])
        st.setdefault("universe", [])

    @property
    def st(self):
        return self.b.state["wild"]

    # ---- setup ----
    def ensure_books(self):
        if self.b.state.get("books") is None:
            self.b.state["books"] = {}
        books = self.b.state["books"]
        if BOOK not in books:
            nb = self.b.new_book(round(self.c["start_balance"], 4))
            nb["since"] = datetime.now(IST).isoformat(timespec="seconds")
            nb["kind"] = "wild"
            books[BOOK] = nb
            self.b.save_state()

    def startup_line(self):
        s = self.st
        if self.c.get("retired"):
            r = s.get("retired")
            return (f"\n{BOOK}: RETIRED" + (f" {r['time'][:16]}, final balance ${r['final_balance']:.2f}" if r else
                                            ": closing every position at market now"))
        return (f"\n{BOOK}: ${self.book()['balance']:.2f} cash, {len([p for p in s['pos'].values() if p['qty']])} "
                f"positions; rebalance daily 00:01 UTC (05:31 IST), gross {self.c['gross']:g}x, top "
                f"{self.c['top_n']} long / {self.c['n_wild']} WILD short"
                + (" - PAUSED (resume with /wildresume)" if s["paused"] else ""))

    def status_lines(self):
        if self.c.get("retired"):
            r = self.st.get("retired") or {}
            return [f"{BOOK}: retired {str(r.get('time', ''))[:10]}, final balance ${self.book()['balance']:.2f}"]
        lv = self.st.get("live") or {}
        return [f"{BOOK}: equity ${lv.get('equity', self.book()['balance']):.2f}, gross ${lv.get('gross', 0):.0f}, "
                f"net ${lv.get('net', 0):+.0f}, {lv.get('longs', 0)} long / {lv.get('shorts', 0)} short"
                + (", PAUSED" if self.st["paused"] else "")]

    def book(self):
        return self.b.state["books"][BOOK]

    # ---- market data ----
    def req(self, path, params=None):
        return self.b.data.request("GET", path, params=params)

    def load_info(self):
        info = self.req("/fapi/v1/exchangeInfo")
        meta = {}
        for s in info.get("symbols") or []:
            if s.get("contractType") != "PERPETUAL" or s.get("quoteAsset") != "USDT":
                continue
            f = {x["filterType"]: x for x in s.get("filters") or []}
            meta[s["symbol"]] = {"step": float(f.get("LOT_SIZE", {}).get("stepSize") or 0),
                                 "tick": float(f.get("PRICE_FILTER", {}).get("tickSize") or 0),
                                 "status": s.get("status"), "base": s.get("baseAsset", ""),
                                 "utype": s.get("underlyingType") or "COIN",
                                 "subtypes": list(s.get("underlyingSubType") or []),
                                 "delivery": int(s.get("deliveryDate") or DEFAULT_DELIVERY_MS * 2)}
        self.meta = meta
        self._t["info"] = time.time()
        return meta

    def tradable(self, sym):
        m = self.meta.get(sym)
        return bool(m) and m["status"] == "TRADING" and m["delivery"] >= DEFAULT_DELIVERY_MS

    def load_marks(self):
        d = self.req("/fapi/v1/premiumIndex")
        self.marks = {x["symbol"]: float(x.get("markPrice") or 0) for x in d or [] if isinstance(x, dict)}
        self.funding_now = {x["symbol"]: float(x["lastFundingRate"]) for x in d or []
                            if isinstance(x, dict) and x.get("lastFundingRate") not in (None, "")}
        self._t["marks"] = time.time()
        return self.marks

    def funding_intervals(self):
        """{symbol: funding interval in hours}; /fapi/v1/fundingInfo lists the coins whose interval is not 8 h"""
        d = self.req("/fapi/v1/fundingInfo")
        return {x["symbol"]: int(x.get("fundingIntervalHours") or 8) for x in d or [] if isinstance(x, dict)}

    def abnormal(self):
        """this rebalance's abnormal-funding coins: {symbol: 8h-equivalent rate}"""
        self.load_marks()
        return abnormal_funding(self.funding_now, self.funding_intervals(), self.c["max_funding_8h"])

    def book_tickers(self):
        d = self.req("/fapi/v1/ticker/bookTicker")
        return {x["symbol"]: (float(x["bidPrice"]), float(x["askPrice"])) for x in d or [] if isinstance(x, dict)}

    def depth(self, sym, limit=20):
        return self.b.data.orderbook(sym, limit)

    # ---- equity ----
    def upnl(self, marks=None):
        m = marks or self.marks
        return sum(p["qty"] * (m.get(s, p["avg"]) - p["avg"]) for s, p in self.st["pos"].items() if p["qty"])

    def equity(self, marks=None):
        return self.book()["balance"] + self.upnl(marks)

    def exposure(self, marks=None):
        m = marks or self.marks
        n = [p["qty"] * m.get(s, p["avg"]) for s, p in self.st["pos"].items() if p["qty"]]
        return sum(abs(x) for x in n), sum(n), sum(1 for x in n if x > 0), sum(1 for x in n if x < 0)

    # ---- tick ----
    def tick(self, now):
        s = self.st
        if self.c.get("retired"):
            if not s.get("retired") and self.job is None:
                self.retire(now)
            return
        if s["orders"]:
            self.work_orders(now)
        if now - self._t["marks"] >= 60:
            try:
                self.load_marks()
                self.update_live(now)
            except Exception:  # noqa: BLE001
                log.exception("WILD marks failed")
        if now - self._t["info"] >= 3600:
            try:
                self.load_info()
                self.delist_check(now)
            except Exception:  # noqa: BLE001
                log.exception("WILD exchange info failed")
        if now - self._t["funding"] >= 300 and any(p["qty"] for p in s["pos"].values()):
            self._t["funding"] = now
            try:
                self.apply_funding()
            except Exception:  # noqa: BLE001
                log.exception("WILD funding failed")
        if self.job is not None:
            if self.job.get("done"):
                job, self.job = self.job, None
                self.start_rebalance(job, now)
            return
        if s["paused"] or s["orders"] or self.b.state.get("paused") or now < self._retry_after:
            return
        if s.get("resize_same_list") and s.get("universe"):
            # one extra rebalance on the stored universe / WILD list (no new ranking), e.g. after a sizing change
            self.job = {"started": now, "same_list": True}
            threading.Thread(target=self.build_plan, args=(self.job, now), daemon=True).start()
            return
        if self.due(now):
            self.job = {"started": now}
            threading.Thread(target=self.build_plan, args=(self.job, now), daemon=True).start()

    def due(self, now):
        last = self.st["last_rebalance"]
        if not last:
            return True                                     # first start: right away, on the last closed days
        d = datetime.fromtimestamp(now, timezone.utc)
        return day_key(last["ts"]) != d.strftime("%Y-%m-%d") and d.hour * 60 + d.minute >= self.c["rebalance_minute"]

    # ---- rebalance: plan (worker thread, data only) ----
    def fetch_days(self, syms, now):
        now_ms = int(now * 1000)

        def one(s):
            try:
                k = self.req("/fapi/v1/klines", {"symbol": s, "interval": "1d", "limit": 25})
                return s, closed_days(k, now_ms)
            except Exception as ex:  # noqa: BLE001
                log.warning("WILD klines %s: %s", s, ex)
                return s, None
        with ThreadPoolExecutor(self.c["fetch_workers"]) as ex:
            res = dict(ex.map(one, syms))
        return {s: k for s, k in res.items() if k}

    def compute(self, now, days=None):
        """the day's universe, WILD list and targets (no state changes). Returns a dict."""
        meta = self.load_info()
        cands = [s for s, m in meta.items() if self.tradable(s) and s not in EXCLUDE and not is_stable(s, m["base"])
                 and not is_commodity(s, m["base"], m.get("utype"), m.get("subtypes"))]
        fund_x = {k: v for k, v in self.abnormal().items() if k in cands}   # abnormal funding: out before ranking
        cands = [s for s in cands if s not in fund_x]
        days = days if days is not None else self.fetch_days(cands, now)
        ranked = rank_universe(days, self.c["top_n"], self.c["min_days"], self.c["rank_days"], self.c["vol_days"])
        valid = [r for r in ranked if r[2] is not None]
        uni = [r[0] for r in valid]
        wild = [r[0] for r in sorted(valid, key=lambda r: -r[2])[:self.c["n_wild"]]]
        marks = self.load_marks()
        eq = self.equity(marks)
        tgt = targets(eq, uni, wild, self.c["gross"])
        latest = max((int(k[-1][0]) for k in days.values() if k), default=0)
        return {"now": now, "candidates": len(cands), "fetched": len(days), "ranked": ranked, "valid": len(valid),
                "funding_x": fund_x,
                "universe": uni, "wild": wild, "vol": {r[0]: r[2] for r in ranked}, "qvol": {r[0]: r[1] for r in ranked},
                "equity": eq, "targets": tgt, "marks": marks, "latest_day": day_key(latest / 1000) if latest else ""}

    def compute_same(self, now):
        """targets on the stored universe and WILD list (no new ranking), at the current equity"""
        s = self.st
        self.load_info()
        fund_x = self.abnormal()
        uni = [x for x in s["universe"] if self.tradable(x) and x not in fund_x
               and not is_commodity(x, self.meta[x]["base"], self.meta[x].get("utype"), self.meta[x].get("subtypes"))]
        wild = [x for x in s["wild"] if x in uni]
        fund_x = {k: v for k, v in fund_x.items() if k in s["universe"]}
        marks = self.load_marks()
        eq = self.equity(marks)
        vol = dict(s.get("wild_vol") or {})
        return {"now": now, "candidates": len(uni), "fetched": len(uni), "ranked": [], "valid": len(uni),
                "funding_x": fund_x,
                "universe": uni, "wild": wild, "vol": vol, "qvol": {}, "equity": eq,
                "targets": targets(eq, uni, wild, self.c["gross"]), "marks": marks,
                "latest_day": (s.get("last_rebalance") or {}).get("latest_day", "")}

    def build_plan(self, job, now):
        try:
            p = self.compute_same(now) if job.get("same_list") else self.compute(now)
            if p["valid"] >= self.c["min_valid"]:
                cur = {s: x["qty"] for s, x in self.st["pos"].items() if x["qty"]}
                # a same-list resize (sizing change) waives the $5 minimum: with E ~ $1,000 every long moves by
                # only $3.75 (15 -> 18.75) and would be skipped, leaving the book net short; the 10% rule stays
                p["orders"] = plan_orders(p["targets"], cur, p["marks"],
                                          0.0 if job.get("same_list") else self.c["skip_usd"], self.c["skip_frac"])
                books = {}
                for s, dq, why in p["orders"]:
                    if dq:
                        try:
                            books[s] = self.depth(s, 20)
                        except Exception as ex:  # noqa: BLE001
                            log.warning("WILD depth %s: %s", s, ex)
                        time.sleep(0.05)
                p["depth"] = books
            job["plan"] = p
        except Exception as ex:  # noqa: BLE001
            log.exception("WILD rebalance plan failed")
            job["error"] = str(ex)[:300]
        job["done"] = True

    # ---- rebalance: start (main thread) ----
    def start_rebalance(self, job, now):
        s = self.st
        if job.get("error"):
            self.b.tg.send(f"{BOOK}: rebalance failed ({job['error'][:200]}). Will retry in a minute.")
            self.b.event("WILD_REBALANCE_FAILED", book=BOOK, error=job["error"])
            self._retry_after = now + 60
            return
        p = job["plan"]
        same = bool(job.get("same_list"))
        if same:
            s.pop("resize_same_list", None)
        if not same and p["valid"] < self.c["min_valid"]:
            s["last_rebalance"] = {"ts": now, "skipped": True, "valid": p["valid"]}
            self.b.save_state()
            msg = (f"{BOOK}: daily data incomplete - only {p['valid']} coins with a valid 14-day volatility "
                   f"(need {self.c['min_valid']}). Rebalance skipped today; positions kept.")
            self.b.tg.send(msg)
            self.b.event("WILD_SKIPPED", book=BOOK, valid=p["valid"], fetched=p["fetched"])
            return
        if not same:
            self.roll_day(now, p["equity"])                 # a same-list resize stays inside the day
        prev_wild, prev_uni = set(s.get("wild") or []), set(s.get("universe") or [])
        fx = p.get("funding_x") or {}
        orders = []
        for sym, dq, why in p["orders"]:
            if not dq:
                continue
            m = self.meta.get(sym, {})
            q = round_step(dq, m.get("step") or 0)
            if why == "close":
                q = -s["pos"][sym]["qty"]
            if not q:
                continue
            bids, asks = p["depth"].get(sym, ([], []))
            dbid, dask = depth_near(bids, asks, self.c["depth_band"])
            nch = n_chunks(q, dask if q > 0 else dbid, self.c["chunk_frac"])
            orders.append(self.new_order(sym, q, why, nch, now))
        s["orders"] = orders
        s["rebalance"] = {"ts": now, "equity": round(p["equity"], 4), "universe": p["universe"], "wild": p["wild"],
                          "latest_day": p["latest_day"],
                          "rows": [{"symbol": sym, "wild_rank": (p["wild"].index(sym) + 1) if sym in p["wild"] else "",
                                    "vol": p["vol"].get(sym), "qvol": p["qvol"].get(sym),
                                    "target": round(p["targets"].get(sym, 0.0), 4),
                                    "before": round(s["pos"].get(sym, {}).get("qty", 0.0) * p["marks"].get(sym, 0), 4),
                                    "action": "skip_funding" if sym in fx else why, "order_qty": dq,
                                    "funding_8h": fx.get(sym)}
                                   for sym, dq, why in p["orders"]]
                                  + [{"symbol": sym, "wild_rank": "", "vol": None, "qvol": None, "target": 0.0,
                                      "before": 0.0, "action": "skip_funding", "order_qty": 0.0, "funding_8h": x}
                                     for sym, x in sorted(fx.items()) if sym not in {o[0] for o in p["orders"]}],
                          "funding_x": {k: round(v, 8) for k, v in fx.items()},
                          "added": sorted(set(p["wild"]) - prev_wild), "removed": sorted(prev_wild - set(p["wild"])),
                          "uni_added": len(set(p["universe"]) - prev_uni), "uni_removed": len(prev_uni - set(p["universe"]))}
        s["wild"], s["universe"] = p["wild"], p["universe"]
        s["wild_vol"] = {w: round(p["vol"][w], 6) for w in p["wild"] if p["vol"].get(w) is not None}
        s["rebalance"]["same_list"] = same
        s["last_rebalance"] = {"ts": now, "equity": round(p["equity"], 4), "orders": len(orders),
                               "latest_day": p["latest_day"], **({"resize": True} if same else {})}
        self.b.save_state()
        self.b.event("WILD_RESIZE" if same else "WILD_REBALANCE", book=BOOK, equity=round(p["equity"], 2), universe=len(p["universe"]),
                     wild=p["wild"], orders=len(orders), latest_day=p["latest_day"])
        if not orders:
            self.finish_rebalance(now)

    def new_order(self, sym, qty, why, chunks, now):
        return {"symbol": sym, "qty": qty, "filled": 0.0, "cost": 0.0, "maker_qty": 0.0, "fees": 0.0, "price": None,
                "intended": None, "chunks": chunks, "t0": now, "reprice_ts": 0, "reason": why}

    # ---- paper execution ----
    def work_orders(self, now, force=False):
        s = self.st
        if not force and now - self._t["fills"] < 2:
            return
        self._t["fills"] = now
        reprice = force or now - self._t["reprice"] >= self.c["reprice_sec"] or any(o["price"] is None for o in s["orders"])
        try:
            bt = self.book_tickers() if reprice else None
            if reprice:
                self._t["reprice"] = now
            last = self.b.all_prices(1.5)
        except Exception:  # noqa: BLE001
            log.exception("WILD order prices failed")
            return
        for o in s["orders"]:
            sym, buy = o["symbol"], o["qty"] > 0
            left = abs(o["qty"]) - o["filled"]
            if left <= 1e-12:
                continue
            if bt and sym in bt:
                o["price"] = bt[sym][0] if buy else bt[sym][1]
                if o["intended"] is None:
                    o["intended"] = o["price"]
            if force or now - o["t0"] >= self.c["work_sec"]:
                self.taker_fill(o, left)
                continue
            if o["price"] is None:
                continue
            k = min(o["chunks"], int((now - o["t0"]) / (self.c["work_sec"] / o["chunks"])) + 1)
            working = abs(o["qty"]) * k / o["chunks"] - o["filled"]
            px = last.get(sym)
            if working > 1e-12 and px and (px < o["price"] if buy else px > o["price"]):
                self.fill(o, min(working, left), o["price"], maker=True)
        done = [o for o in s["orders"] if abs(o["qty"]) - o["filled"] <= 1e-12]
        if done:
            for o in done:
                self.log_order(o)
            s["orders"] = [o for o in s["orders"] if o not in done]
            self.b.save_state()
            if not s["orders"] and s.get("rebalance"):
                self.finish_rebalance(now)

    def taker_fill(self, o, qty):
        buy = o["qty"] > 0
        try:
            bids, asks = self.depth(o["symbol"], 20)
        except Exception:  # noqa: BLE001
            bids, asks = [], []
        levels = asks if buy else bids
        if not levels:
            px = self.marks.get(o["symbol"]) or o["price"] or 0.0
            levels = [(px, qty)]
        if o["intended"] is None:
            o["intended"] = levels[0][0]
        avg, _ = walk_book(levels, qty)
        self.fill(o, qty, avg, maker=False)

    def fill(self, o, qty, price, maker):
        sym = o["symbol"]
        signed = qty if o["qty"] > 0 else -qty
        fee = qty * price * (self.c["maker_fee"] if maker else self.c["taker_fee"])
        pos = self.st["pos"].setdefault(sym, {"qty": 0.0, "avg": 0.0, "since": time.time()})
        if not pos["qty"]:
            pos["since"] = time.time()
        real = apply_fill(pos, signed, price)
        if not pos["qty"]:
            self.st["pos"].pop(sym, None)
        bk = self.book()
        bk["balance"] = round(bk["balance"] + real - fee, 8)
        o["filled"] += qty
        o["cost"] += qty * price
        o["fees"] += fee
        if maker:
            o["maker_qty"] += qty
        self.st["fees_total"] = round(self.st["fees_total"] + fee, 8)
        if self.st.get("day"):
            self.st["day"]["fees"] = round(self.st["day"]["fees"] + fee, 8)

    def log_order(self, o):
        avg = o["cost"] / o["filled"] if o["filled"] else 0.0
        buy = o["qty"] > 0
        it = o["intended"] or avg
        slip = ((avg / it - 1) * (1 if buy else -1) * 100) if it else 0.0
        row = {"time_ist": ist(time.time()), "symbol": o["symbol"], "side": "BUY" if buy else "SELL",
               "qty": f"{abs(o['qty']):.8g}", "intended_price": f"{it:.8g}", "avg_fill": f"{avg:.8g}",
               "maker_share": f"{o['maker_qty'] / o['filled']:.3f}" if o["filled"] else "",
               "slippage_pct": f"{slip:.4f}", "fees": f"{o['fees']:.6f}", "chunks": o["chunks"],
               "reason": o["reason"], "notional": f"{o['cost']:.4f}"}
        self.append("orders.csv", ORDER_COLS, [row])
        r = self.st.get("rebalance")
        if r:
            r.setdefault("fills", {})[o["symbol"]] = {"avg": avg, "fees": o["fees"]}

    def close_all(self, now, reason):
        """everything at market (taker walk), working orders dropped"""
        s = self.st
        for o in s["orders"]:
            if o["filled"]:
                self.log_order(o)
        s["orders"] = []
        for sym, p in list(s["pos"].items()):
            if p["qty"]:
                o = self.new_order(sym, -p["qty"], reason, 1, now)
                self.taker_fill(o, abs(o["qty"]))
                self.log_order(o)
        self.b.save_state()

    def close_symbol(self, sym, now, reason):
        p = self.st["pos"].get(sym)
        self.st["orders"] = [o for o in self.st["orders"] if o["symbol"] != sym]
        if p and p["qty"]:
            o = self.new_order(sym, -p["qty"], reason, 1, now)
            self.taker_fill(o, abs(o["qty"]))
            self.log_order(o)
        self.b.save_state()

    # ---- after a rebalance ----
    def finish_rebalance(self, now):
        s = self.st
        r = s.pop("rebalance", None)
        if not r:
            return
        try:
            self.load_marks()
        except Exception:  # noqa: BLE001
            pass
        marks = self.marks
        fills = r.get("fills") or {}
        rows = []
        for x in r["rows"]:
            sym = x["symbol"]
            after = s["pos"].get(sym, {}).get("qty", 0.0) * marks.get(sym, 0)
            f = fills.get(sym) or {}
            rows.append({"time_utc": datetime.fromtimestamp(r["ts"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                         "time_ist": ist(r["ts"]), "equity": f"{r['equity']:.4f}", "universe": len(r["universe"]),
                         "wild_rank": x["wild_rank"], "symbol": sym,
                         "vol_14d": "" if x["vol"] is None else f"{x['vol']:.6f}",
                         "avg_qvol_7d": "" if x["qvol"] is None else f"{x['qvol']:.0f}",
                         "target_usd": f"{x['target']:.4f}", "before_usd": f"{x['before']:.4f}", "action": x["action"],
                         "order_qty": f"{x['order_qty']:.8g}", "after_usd": f"{after:.4f}",
                         "avg_fill": f"{f['avg']:.8g}" if f else "", "fees": f"{f['fees']:.6f}" if f else "",
                         "funding_8h_pct": "" if x.get("funding_8h") is None else f"{x['funding_8h'] * 100:.4f}"})
        rows.sort(key=lambda z: (z["wild_rank"] == "", z["wild_rank"] if z["wild_rank"] != "" else 0, z["symbol"]))
        self.append("decisions.csv", DECISION_COLS, rows)
        self.snapshot(now)
        self.update_live(now)
        eq = self.equity()
        gross, net, nl, ns = self.exposure()
        d = s.get("day") or {}
        prev = s.get("prev_day") or {}
        start = self.book()["start"]
        lines = [(f"{BOOK} resized {ist(now)[11:16]} IST on the same list (sizing change, no new ranking)"
                  if r.get("same_list") else
                  f"{BOOK} rebalanced {ist(now)[11:16]} IST (daily candles to {r.get('latest_day')} UTC)"),
                 f"Equity ${eq:,.2f} ({(eq / start - 1) * 100:+.2f}% since start, ${start:,.0f})",
                 f"Day: {prev.get('pnl_pct', 0):+.2f}% (${prev.get('pnl', 0):+,.2f}) | fees ${prev.get('fees', 0) + d.get('fees', 0):.2f}, "
                 f"funding ${prev.get('funding', 0) + d.get('funding', 0):+.2f}",
                 f"Gross ${gross:,.0f} ({gross / eq if eq else 0:.2f}x), net ${net:+,.0f} | {nl} long, {ns} short",
                 f"WILD in: {', '.join(x.replace('USDT', '') for x in r['added']) or 'none'}",
                 f"WILD out: {', '.join(x.replace('USDT', '') for x in r['removed']) or 'none'}",
                 f"Universe: +{r['uni_added']} / -{r['uni_removed']} coins",
                 f"Abnormal funding (|8h| > {self.c['max_funding_8h'] * 100:.2f}%): {len(r.get('funding_x') or {})} coins "
                 f"left out" + (f" ({', '.join(x.replace('USDT', '') for x in sorted(r['funding_x'], key=lambda k: -abs(r['funding_x'][k]))[:8])}"
                                f"{' ...' if len(r['funding_x']) > 8 else ''})" if r.get("funding_x") else "")]
        self.b.tg.send("\n".join(lines))
        self.b.event("WILD_DONE", book=BOOK, equity=round(eq, 2), gross=round(gross, 2), net=round(net, 2),
                     longs=nl, shorts=ns, added=r["added"], removed=r["removed"])
        s["prev_day"] = None
        self.b.save_state()

    def roll_day(self, now, eq):
        """close the previous rebalance day (daily.csv) and start a new one at this rebalance's equity"""
        s = self.st
        d = s.get("day")
        if d:
            pnl = eq - d["e0"]
            gross, net, nl, ns = self.exposure()
            row = {"day_utc": d["key"], "equity_start": f"{d['e0']:.4f}", "equity_end": f"{eq:.4f}",
                   "pnl": f"{pnl:.4f}", "pnl_pct": f"{pnl / d['e0'] * 100 if d['e0'] else 0:.4f}",
                   "price_pnl": f"{pnl + d['fees'] - d['funding']:.4f}", "fees": f"{d['fees']:.4f}",
                   "funding": f"{d['funding']:.4f}", "gross": f"{gross:.2f}", "net": f"{net:.2f}",
                   "longs": nl, "shorts": ns}
            self.append("daily.csv", DAILY_COLS, [row])
            s["prev_day"] = {"pnl": pnl, "pnl_pct": pnl / d["e0"] * 100 if d["e0"] else 0,
                             "fees": d["fees"], "funding": d["funding"]}
        s["day"] = {"key": day_key(now), "e0": eq, "fees": 0.0, "funding": 0.0}

    def snapshot(self, now):
        m = self.marks
        w = set(self.st.get("wild") or [])
        rows = [{"time_ist": ist(now), "symbol": sym, "qty": f"{p['qty']:.8g}", "avg_entry": f"{p['avg']:.8g}",
                 "mark": f"{m.get(sym, 0):.8g}", "notional": f"{p['qty'] * m.get(sym, 0):.4f}",
                 "upnl": f"{p['qty'] * (m.get(sym, p['avg']) - p['avg']):.4f}", "wild": int(sym in w)}
                for sym, p in sorted(self.st["pos"].items()) if p["qty"]]
        self.append("positions.csv", POS_COLS, rows)

    def update_live(self, now):
        """for the dashboard (mintoro-api reads state.json): equity, exposure, the shorts with their P&L"""
        s = self.st
        m = self.marks
        eq = self.equity()
        gross, net, nl, ns = self.exposure()
        shorts = sorted(([sym, round(p["qty"] * m.get(sym, p["avg"]), 2),
                          round(p["qty"] * (m.get(sym, p["avg"]) - p["avg"]), 2)]
                         for sym, p in s["pos"].items() if p["qty"] < 0), key=lambda x: -x[2])
        d = s.get("day") or {}
        s["live"] = {"ts": int(now), "equity": round(eq, 4), "upnl": round(self.upnl(), 4), "gross": round(gross, 2),
                     "net": round(net, 2), "longs": nl, "shorts": ns, "short_list": shorts,
                     "day_start": round(d.get("e0", eq), 4), "day_fees": round(d.get("fees", 0), 4),
                     "day_funding": round(d.get("funding", 0), 4)}
        if s["peak"] is None or eq > s["peak"]:
            s["peak"] = round(eq, 4)
            s["dd_alerted"] = False
        dd = 1 - eq / s["peak"] if s["peak"] else 0
        if not s["paused"] and dd >= self.c["dd_kill"]:
            self.close_all(now, "DD_KILL")
            s["paused"] = True
            eq2 = self.equity()
            self.b.tg.send(f"{BOOK}: equity ${eq2:,.2f} is {dd * 100:.0f}% below its peak ${s['peak']:,.2f}. "
                           f"Everything closed at market; the book is PAUSED. Resume with /wildresume.")
            self.b.event("WILD_DD_KILL", book=BOOK, equity=round(eq2, 2), peak=s["peak"], dd=round(dd, 4))
        elif not s["dd_alerted"] and dd >= self.c["dd_alert"]:
            s["dd_alerted"] = True
            self.b.tg.send(f"{BOOK}: equity ${eq:,.2f} is {dd * 100:.0f}% below its peak ${s['peak']:,.2f} "
                           f"(alert at {self.c['dd_alert'] * 100:.0f}%, close-all at {self.c['dd_kill'] * 100:.0f}%).")
            self.b.event("WILD_DD_ALERT", book=BOOK, equity=round(eq, 2), peak=s["peak"], dd=round(dd, 4))
        self.b.save_state()

    def delist_check(self, now):
        for sym in [x for x, p in self.st["pos"].items() if p["qty"]]:
            if not self.tradable(sym):
                m = self.meta.get(sym) or {}
                why = (f"status {m.get('status')}" if m and m.get("status") != "TRADING"
                       else f"delisting {datetime.fromtimestamp(m['delivery'] / 1000, IST):%d %b %H:%M} IST" if m
                       else "no longer listed")
                self.close_symbol(sym, now, "DELIST")
                self.b.tg.send(f"{BOOK}: {sym} closed at market ({why}).")
                self.b.event("WILD_DELIST_CLOSE", book=BOOK, symbol=sym, why=why)

    def apply_funding(self):
        s = self.st
        # look back 2 h from the newest record seen, so a record published late is still picked up once
        start = (int(s["funding_ts"]) - 7_200_000) if s["funding_ts"] else int((time.time() - 3600) * 1000)
        seen = s["funding_seen"]
        recs = []
        for _ in range(10):
            d = self.req("/fapi/v1/fundingRate", {"startTime": start + 1, "limit": 1000})
            if not d:
                break
            recs += d
            if len(d) < 1000:
                break
            start = max(int(x["fundingTime"]) for x in d)
        rows, tot = [], 0.0
        for x in sorted(recs, key=lambda x: int(x["fundingTime"])):
            ft = int(x["fundingTime"])
            key = f"{x['symbol']}|{ft}"
            if key in seen:
                continue
            seen[key] = ft
            p = s["pos"].get(x["symbol"])
            s["funding_ts"] = max(int(s["funding_ts"]), ft)
            if not p or not p["qty"] or p.get("since", 0) * 1000 > ft:
                continue
            mark = float(x.get("markPrice") or 0) or self.marks.get(x["symbol"], p["avg"])
            rate = float(x["fundingRate"])
            pay = funding_payment(p["qty"], mark, rate)
            tot += pay
            rows.append({"funding_time_ist": ist(ft / 1000), "symbol": x["symbol"], "rate": f"{rate:.8f}",
                         "mark": f"{mark:.8g}", "qty": f"{p['qty']:.8g}", "notional": f"{p['qty'] * mark:.4f}",
                         "payment": f"{pay:.6f}"})
        cut = int(time.time() * 1000) - 2 * 86_400_000
        for k in [k for k, v in seen.items() if v < cut]:
            del seen[k]
        if rows:
            bk = self.book()
            bk["balance"] = round(bk["balance"] + tot, 8)
            s["funding_total"] = round(s["funding_total"] + tot, 8)
            if s.get("day"):
                s["day"]["funding"] = round(s["day"]["funding"] + tot, 8)
            self.append("funding.csv", FUND_COLS, rows)
        if rows or recs:
            self.b.save_state()

    # ---- retire (16 Dec 2026) ----
    def retire(self, now, reason="MANUAL CLOSE (retire)"):
        """Close every position at market (taker walk of the live book, taker fees), after the funding still due;
        write the last day's daily.csv row and keep the history in state.json wild["retired"]. No Telegram."""
        s = self.st
        try:
            self.apply_funding()
        except Exception:  # noqa: BLE001
            log.exception("WILD funding before retire failed")
        try:
            self.load_marks()
        except Exception:  # noqa: BLE001
            log.exception("WILD marks before retire failed")
        eq_before = self.equity()
        fees0 = s["fees_total"]
        n_open = len([p for p in s["pos"].values() if p["qty"]])
        s.pop("rebalance", None)
        self.close_all(now, reason)
        bk = self.book()
        bal = round(bk["balance"], 4)
        self.roll_day(now, bal)
        s["day"], s["prev_day"] = None, None
        curve = [{"time": bk.get("since"), "balance": round(bk["start"], 4)}]
        try:
            with open(os.path.join(self.dir, "daily.csv"), newline="") as fh:
                rows = list(csv.DictReader(fh))
            for r in rows[:-1]:                              # each day closes at the next day's 00:01 UTC rebalance
                t = datetime.strptime(r["day_utc"], "%Y-%m-%d").replace(tzinfo=timezone.utc) + timedelta(days=1, minutes=1)
                curve.append({"time": t.astimezone(IST).isoformat(timespec="seconds"), "balance": round(float(r["equity_end"]), 4),
                              "pnl": round(float(r["pnl"]), 4)})
            days = [float(r["pnl"]) for r in rows]
        except Exception:  # noqa: BLE001
            log.exception("WILD daily.csv read failed")
            days = []
        curve.append({"time": datetime.fromtimestamp(now, IST).isoformat(timespec="seconds"), "balance": bal,
                      "pnl": round(days[-1], 4) if days else None})
        s["paused"] = True
        s["retired"] = {"time": datetime.fromtimestamp(now, IST).isoformat(timespec="seconds"), "reason": reason,
                        "closed_positions": n_open, "equity_before": round(eq_before, 4),
                        "close_fees": round(s["fees_total"] - fees0, 6), "final_balance": bal,
                        "fees_total": round(s["fees_total"], 6), "funding_total": round(s["funding_total"], 6),
                        "days": len(days), "up_days": sum(1 for d in days if d > 0),
                        "down_days": sum(1 for d in days if d <= 0), "curve": curve}
        s["live"] = {"ts": int(now), "equity": bal, "upnl": 0.0, "gross": 0.0, "net": 0.0, "longs": 0, "shorts": 0,
                     "day_start": bal, "day_fees": 0.0, "day_funding": 0.0, "short_list": []}
        self.b.save_state()
        self.b.event("WILD_RETIRED", book=BOOK, closed=n_open, balance=bal, fees_total=round(s["fees_total"], 4),
                     funding_total=round(s["funding_total"], 4))
        log.info("%s retired: %d positions closed at market, balance $%.2f, fees $%.4f, funding $%+.4f",
                 BOOK, n_open, bal, s["fees_total"], s["funding_total"])
        return s["retired"]

    # ---- commands ----
    def resume(self):
        s = self.st
        if self.c.get("retired"):
            return f"{BOOK} is retired (16 Dec 2026): no more trading."
        if not s["paused"]:
            return f"{BOOK} is not paused."
        s["paused"] = False
        s["peak"] = round(self.equity(), 4)              # drawdown counted again from here
        s["dd_alerted"] = False
        s["last_rebalance"] = None                       # rebalance right away
        self.b.save_state()
        self.b.event("WILD_RESUMED", book=BOOK, equity=s["peak"])
        return f"{BOOK} resumed at ${s['peak']:,.2f}: rebalancing now."

    # ---- files ----
    def append(self, name, cols, rows):
        if not rows:
            return
        path = os.path.join(self.dir, name)
        new = not os.path.exists(path)
        if not new:                                  # a column added since the file was started: rewrite the header
            with open(path, newline="") as fh:
                head = next(csv.reader(fh), [])
            if head != cols:
                with open(path, newline="") as fh:
                    old = list(csv.DictReader(fh))
                tmp = path + ".tmp"
                with open(tmp, "w", newline="") as fh:
                    w = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore")
                    w.writeheader()
                    w.writerows(old)
                os.replace(tmp, path)
        with open(path, "a", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=cols)
            if new:
                w.writeheader()
            w.writerows(rows)

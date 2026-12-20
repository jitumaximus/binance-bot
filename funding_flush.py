"""
FUNDING FLUSH (16 Dec 2026): one $1,000 PAPER book, short only. PAPER ONLY: no order is ever sent (refuses live,
like rsi1h.py / wild.py); started by bot.py when FLUSH_ENABLED=1 (default) in paper mode on EXCHANGE=binance.
Backtest: trading-lab scripts/crypto_funding_book.py, crypto_funding_control.py.

Idea: when funding is deeply negative, holders who were long only to collect it sell right after the settlement.
We short 5 min after the settlement and are always flat before the next one, so we never pay funding.

Universe: Binance USDT-M perpetuals, status TRADING, 24h quoteVolume >= $20M (/fapi/v1/ticker/24hr "quoteVolume",
already USDT).
Data (light): one bulk /fapi/v1/premiumIndex a minute (lastFundingRate, nextFundingTime, markPrice). At 1 min before
a coin's nextFundingTime T its predicted rate is recorded (rates <= -0.05% only); after T the settled rate comes from
/fapi/v1/fundingRate (symbol, limit 1), else the recorded prediction. 5m klines only for coins at <= -0.10%.
Entry, evaluated at T + 5 min: settled rate <= -0.10% and 4h return < -5% (close of the 5m candle ending at T vs
close of the 5m candle ending at T - 4h) -> SHORT at the last price minus 0.04% slippage. More signals than free
slots: the most negative funding first.
Sizing: margin 25% of the book's balance per trade, 5x isolated (notional 125% of the balance); at most 4 open.
Exit, checked every minute (prices every 15 s): T + 60 min; 5 min before the coin's ACTUAL next funding time (read at
entry, re-read every minute: Binance can switch a coin to 1h); stop at entry x 1.15 (filled at max(stop, price) +
slippage); liquidation emulated at entry x 1.195 (the full margin is lost, "LIQUIDATED"). Still open 1 min before
a settlement -> "SAFETY EXIT" at once. Funding paid should always be 0: it is computed and logged anyway, and a
non-zero amount is sent to Telegram.
Costs: taker 0.05% + 18% GST each side + 0.04% slippage each side (~0.19% round trip).
Profit trail (17 Dec 2026, FLUSH_TRAIL_START / FLUSH_TRAIL_GAP, 5% / 5%): the lowest price since entry is kept per
trade; once it is >= 5% below the entry, stop = min(stop, lowest x 1.05), only ever down (saved in state.json). A
trailed stop that is hit exits "PROFIT TRAIL", filled like a STOP; the original stop stays in "orig_stop". While a
trade is open prices are checked every 5 s (FLUSH_PRICE_EVERY_S) on a price snapshot at most 4 s old.
Order-book impact (16 Dec 2026, bookimpact.py): at every paper fill one 50-level depth call; the fill is the worse of
the 0.04% assumption and the book's price (stops: of the stop fill and max(stop, book price)); logged per fill.
Logs: trades.csv (strategy FUNDING FLUSH; synced to trading-lab delta2_logs) and data/funding_flush/trades.csv (the
full per-trade record); events.jsonl FLUSH_ENTRY / FLUSH_EXIT. State: state.json "flush" (+ books["FUNDING FLUSH"]).
Telegram: one message at entry, one at exit; /ff (status), /ffclose SYMBOL | all (manual close). Each entry is also a
crypto alert (alerts.py, the NSE4 alerts instance).
Pause (20 Dec 2026, FLUSH_PAUSED=1 in .env): no new entries; settlements are still recorded and logged as "paused", open
trades exit by their normal rules, the balance is kept. FLUSH_PAUSED=0 (or removed) + a restart resumes.
"""
import csv
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import bookimpact as BI

log = logging.getLogger("bot")
IST = ZoneInfo("Asia/Kolkata")
BOOK = "FUNDING FLUSH"
BOOKS = (BOOK,)
TRADE_COLS = ["symbol", "settlement_time_ist", "interval_h", "funding_rate", "rate_source", "ret_4h_pct",
              "quote_volume_24h", "entry_time_ist", "entry_price", "qty", "notional", "margin", "stop",
              "planned_exit_ist", "exit_time_ist", "exit_price", "exit_reason", "fees", "funding_paid", "pnl_usd",
              "pnl_pct_margin", "balance_after", "orig_stop", "lowest_price", "trail"] + \
    ["entry_" + k for k in BI.FIELDS] + ["exit_" + k for k in BI.FIELDS]     # 16 Dec 2026: order-book impact


def load_cfg(env=None):
    e = os.environ if env is None else env

    def f(k, d):
        try:
            return float(e.get(k, d))
        except (TypeError, ValueError):
            return float(d)
    return dict(
        enabled=str(e.get("FLUSH_ENABLED", "1")).strip().lower() in ("1", "true", "yes", "on"),
        start_balance=f("FLUSH_START_BALANCE", 1000), rate_th=f("FLUSH_RATE_TH", -0.0010),
        record_th=f("FLUSH_RECORD_TH", -0.0005), ret_cut=f("FLUSH_RET4H_CUT", -0.05),
        min_qvol=f("FLUSH_MIN_QVOL", 20_000_000), margin_frac=f("FLUSH_MARGIN_FRAC", 0.25),
        leverage=f("FLUSH_LEVERAGE", 5), max_open=int(f("FLUSH_MAX_OPEN", 4)),
        hold_s=int(f("FLUSH_HOLD_MIN", 60) * 60), entry_delay_s=int(f("FLUSH_ENTRY_DELAY_MIN", 5) * 60),
        pre_funding_s=int(f("FLUSH_PRE_FUNDING_MIN", 5) * 60), stop_pct=f("FLUSH_STOP_PCT", 0.15),
        liq_pct=f("FLUSH_LIQ_PCT", 0.195), taker_fee=f("FLUSH_TAKER_FEE", 0.0005) * 1.18,
        slip=f("FLUSH_SLIP", 0.0004), price_every_s=f("FLUSH_PRICE_EVERY_S", 5),
        trail_start=f("FLUSH_TRAIL_START", 0.05), trail_gap=f("FLUSH_TRAIL_GAP", 0.05),
        paused=str(e.get("FLUSH_PAUSED", "0")).strip().lower() in ("1", "true", "yes", "on"))


# ---------------- pure rules (unit-tested) ----------------
def ret_4h(klines, t_ms):
    """4h return at settlement t_ms (ms): close of the 5m candle ending at T / close of the 5m candle ending at
    T - 4h - 1. klines: [{"time": open time (s), "close"}]. None if either candle is missing."""
    by = {int(k["time"]): float(k["close"]) for k in klines}
    t = int(t_ms // 1000)
    a, b = by.get(t - 300), by.get(t - 4 * 3600 - 300)
    if not a or not b:
        return None
    return a / b - 1


def rank_signals(cands, free):
    """cands: [{"symbol", "rate", ...}] that passed both rules -> the most negative funding first, at most free."""
    return sorted(cands, key=lambda c: (c["rate"], c["symbol"]))[:max(0, free)]


def size(balance, price, c):
    margin = balance * c["margin_frac"]
    notional = margin * c["leverage"]
    return margin, notional, notional / price if price > 0 else 0.0


def exit_by(t_ms, next_funding_ms, c):
    """seconds: T + hold, or pre_funding before the coin's next settlement, whichever is first"""
    return min(t_ms / 1000 + c["hold_s"], next_funding_ms / 1000 - c["pre_funding_s"])


def short_pnl(entry, exit_, qty, c):
    """(gross, fees): entry / exit are fill prices (slippage included); fees = taker x 1.18 on both sides"""
    gross = (entry - exit_) * qty
    fees = (entry + exit_) * qty * c["taker_fee"]
    return gross, fees


def trail_stop(entry, low, stop, c):
    """the short's stop after a new lowest price: once low <= entry x (1 - start), min(stop, low x (1 + gap));
    never up. Returns (stop, trailing?)"""
    if low <= entry * (1 - c["trail_start"]) + 1e-12:
        return min(stop, low * (1 + c["trail_gap"])), True
    return stop, False


def locked_pct(p):
    """the price move a short locks in at its stop (+ = profit), % of the entry"""
    return (p["entry"] - p["stop"]) / p["entry"] * 100 if p.get("entry") else 0.0


def funding_on_short(qty, mark, rate):
    """what a short of qty pays at a settlement (+ = paid): shorts pay when the rate is negative"""
    return -rate * qty * mark


def ist(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%Y-%m-%d %H:%M:%S")


# ---------------- the book ----------------
class Flush:
    def __init__(self, bot, cfg=None):
        self.b = bot
        self.c = cfg or load_cfg()
        self.dir = os.path.join(bot.cfg["data_dir"], "data", "funding_flush")
        os.makedirs(self.dir, exist_ok=True)
        self._t = {"pi": 0, "qv": 0, "info": 0, "px": 0}
        self.pi = {}                         # symbol -> {"rate", "nft" (ms), "mark"} from the last premiumIndex
        self.qvol = {}                       # symbol -> 24h quote volume (USDT)
        self.trading = set()                 # TRADING perpetuals
        st = bot.state.setdefault("flush", {})
        st.setdefault("pos", [])             # open paper shorts
        st.setdefault("recorded", {})        # "SYM|T" -> {"symbol", "t" (ms), "rate"}: predicted rate at T - 1 min
        st.setdefault("done", {})            # "SYM|T" -> evaluated (kept 2 days)
        st.setdefault("fees_total", 0.0)
        st.setdefault("funding_total", 0.0)
        st.setdefault("last_check", None)    # the last T+5 evaluation (for the dashboard)
        st.setdefault("watch", [])           # coins at <= the threshold now (for the dashboard)
        st["paused"] = bool(self.c.get("paused"))   # 20 Dec 2026: FLUSH_PAUSED=1 -> no new entries

    @property
    def st(self):
        return self.b.state["flush"]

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
            nb["kind"] = "flush"
            books[BOOK] = nb
            self.b.save_state()

    def startup_line(self):
        if self.c.get("paused"):
            return (f"\n{BOOK} [PAPER]: PAUSED (FLUSH_PAUSED=1): no new entries; ${self.book()['balance']:.2f}, "
                    f"{len(self.st['pos'])} open (exit by their normal rules)")
        return (f"\n{BOOK} [PAPER]: ${self.book()['balance']:.2f}, {len(self.st['pos'])} open | short 5 min after a "
                f"settlement at <= {self.c['rate_th'] * 100:.2f}% funding after a 4h drop below "
                f"{self.c['ret_cut'] * 100:.0f}% | 24h vol >= ${self.c['min_qvol'] / 1e6:.0f}M | margin "
                f"{self.c['margin_frac'] * 100:.0f}% x {self.c['leverage']:g}x, max {self.c['max_open']} | exit 60 min or "
                f"5 min before the next settlement, stop +{self.c['stop_pct'] * 100:.0f}%")

    def status_lines(self):
        now = time.time()
        out = [f"{BOOK}: ${self.book()['balance']:.2f} (start ${self.book()['start']:.0f}), {self.book()['trades']} "
               f"trades, {self.book()['wins']} won, {len(self.st['pos'])} open"
               + (" | PAUSED: no new entries" if self.c.get("paused") else "")]
        for p in self.st["pos"]:
            trail = (f" | trail on, locks {locked_pct(p):+.2f}% (low {p.get('low', p['entry']):.6g})"
                     if p.get("trail_on") else "")
            out.append(f"  SHORT {p['symbol']} @ {p['entry']:.6g} stop {p['stop']:.6g}{trail} | exit in "
                       f"{max(0, int(p['exit_by'] - now)) // 60} min (by {ist(p['exit_by'])[11:16]} IST)")
        return out

    # ---- market data ----
    def req(self, path, params=None):
        return self.b.data.request("GET", path, params=params)

    def load_info(self):
        d = self.req("/fapi/v1/exchangeInfo")
        self.trading = {s["symbol"] for s in (d or {}).get("symbols", [])
                        if s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT"
                        and s.get("status") == "TRADING"}

    def load_qvol(self):
        d = self.req("/fapi/v1/ticker/24hr")
        self.qvol = {x["symbol"]: float(x.get("quoteVolume") or 0) for x in d or [] if isinstance(x, dict)}

    def load_pi(self):
        d = self.req("/fapi/v1/premiumIndex")
        out = {}
        for x in d or []:
            try:
                out[x["symbol"]] = {"rate": float(x.get("lastFundingRate") or 0), "nft": int(x.get("nextFundingTime") or 0),
                                    "mark": float(x.get("markPrice") or 0)}
            except (KeyError, TypeError, ValueError):
                continue
        self.pi = out

    def universe(self):
        return {s for s in self.trading if self.qvol.get(s, 0) >= self.c["min_qvol"]}

    def settled_rate(self, sym, t_ms, predicted):
        try:
            d = self.req("/fapi/v1/fundingRate", {"symbol": sym, "limit": 1})
            if d and abs(int(d[-1]["fundingTime"]) - t_ms) < 120_000:
                return float(d[-1]["fundingRate"]), "settled"
        except Exception as ex:  # noqa: BLE001
            log.warning("FLUSH fundingRate %s: %s", sym, ex)
        return predicted, "predicted"

    def klines_4h(self, sym, t_ms):
        d = self.req("/fapi/v1/klines", {"symbol": sym, "interval": "5m", "endTime": int(t_ms), "limit": 52})
        return [{"time": int(k[0]) // 1000, "close": float(k[4])} for k in d or []]

    def price(self, sym):
        px = self.b.all_prices(max_age=5).get(sym)
        return px or (self.pi.get(sym) or {}).get("mark")

    # ---- the loop ----
    def tick(self, now):
        day = BI.summary_due(self.b.state, BOOK, now)       # 16 Dec 2026: the day's book slippage, once a day
        if day:
            self.b.tg.send(f"Day summary {day} (New York date) - " + BI.day_line(self.b.state, BOOK, day))
        try:
            if now - self._t["info"] >= 3600 or not self.trading:
                self._t["info"] = now
                self.load_info()
            if now - self._t["qv"] >= 600 or not self.qvol:
                self._t["qv"] = now
                self.load_qvol()
        except Exception:  # noqa: BLE001
            log.exception("FLUSH universe failed")
        if now - self._t["pi"] >= 60:
            self._t["pi"] = now
            try:
                self.load_pi()
                self.record(now)
                self.check_exits(now, minute=True)
                self.evaluate(now)
            except Exception:  # noqa: BLE001
                log.exception("FLUSH minute job failed")
        if self.st["pos"] and now - self._t["px"] >= self.c["price_every_s"]:
            self._t["px"] = now
            try:
                self.check_exits(now, minute=False)
            except Exception:  # noqa: BLE001
                log.exception("FLUSH price check failed")

    def record(self, now):
        """1 min before each coin's settlement: its predicted rate (only rates that could pass)."""
        uni = self.universe()
        rec = self.st["recorded"]
        watch = []
        for sym, x in self.pi.items():
            if sym not in uni or not x["nft"]:
                continue
            if x["rate"] <= self.c["rate_th"]:
                watch.append([sym, x["rate"], x["nft"]])
            left = x["nft"] / 1000 - now
            if 0 < left <= 90 and x["rate"] <= self.c["record_th"]:
                key = f"{sym}|{x['nft']}"
                if key not in rec:
                    rec[key] = {"symbol": sym, "t": x["nft"], "rate": x["rate"], "qvol": self.qvol.get(sym, 0)}
                    log.info("FLUSH recorded %s predicted %.4f%% for the %s settlement", sym, x["rate"] * 100,
                             ist(x["nft"] / 1000)[11:16])
        self.st["watch"] = sorted(watch, key=lambda w: w[1])[:30]
        cut = (now - 2 * 86400) * 1000
        for d in (rec, self.st["done"]):
            for k in [k for k, v in d.items() if (v.get("t") if isinstance(v, dict) else v) < cut]:
                del d[k]
        self.b.save_state()

    def evaluate(self, now):
        """At T + 5 min: settled rate, 4h return, then entries (most negative funding first)."""
        rec, done = self.st["recorded"], self.st["done"]
        due = [(k, r) for k, r in rec.items() if k not in done and now >= r["t"] / 1000 + self.c["entry_delay_s"]]
        if not due:
            return
        cands, checked = [], []
        if self.c.get("paused"):                             # 20 Dec 2026: no new entries, nothing else changes
            for k, r in due:
                done[k] = r["t"]
                checked.append({"symbol": r["symbol"], "result": "paused: no new entries (FLUSH_PAUSED=1)"})
            self.st["last_check"] = {"time": datetime.fromtimestamp(now, IST).isoformat(timespec="seconds"),
                                     "checked": checked[-20:]}
            for c in checked:
                log.info("FLUSH %s: %s", c["symbol"], c["result"])
            self.b.save_state()
            return
        for k, r in due:
            done[k] = r["t"]
            late = now - (r["t"] / 1000 + self.c["entry_delay_s"])
            if late > 180:                                   # bot was down / busy: too late for this settlement
                checked.append({"symbol": r["symbol"], "result": f"skipped: evaluated {late / 60:.0f} min late"})
                continue
            rate, src = self.settled_rate(r["symbol"], r["t"], r["rate"])
            row = {"symbol": r["symbol"], "t": r["t"], "rate": rate, "src": src, "qvol": r.get("qvol", 0)}
            if rate > self.c["rate_th"]:
                checked.append({"symbol": r["symbol"], "rate": rate, "result": "rate above the threshold"})
                continue
            try:
                ret = ret_4h(self.klines_4h(r["symbol"], r["t"]), r["t"])
            except Exception as ex:  # noqa: BLE001
                log.warning("FLUSH klines %s: %s", r["symbol"], ex)
                ret = None
            row["ret"] = ret
            if ret is None or ret >= self.c["ret_cut"]:
                checked.append({"symbol": r["symbol"], "rate": rate, "ret_4h": ret,
                                "result": "no 4h candles" if ret is None else "4h drop too small"})
                continue
            cands.append(row)
        free = self.c["max_open"] - len(self.st["pos"])
        held = {p["symbol"] for p in self.st["pos"]}
        cands = [x for x in cands if x["symbol"] not in held]
        take = rank_signals(cands, free)
        for x in cands:
            if x not in take:
                checked.append({"symbol": x["symbol"], "rate": x["rate"], "ret_4h": x["ret"], "result": "no free slot"})
        for x in take:
            res = self.enter(x, now)
            checked.append({"symbol": x["symbol"], "rate": x["rate"], "ret_4h": x["ret"], "result": res})
        self.st["last_check"] = {"time": datetime.fromtimestamp(now, IST).isoformat(timespec="seconds"),
                                 "checked": checked[-20:]}
        for c in checked:
            log.info("FLUSH %s: %s", c["symbol"], c["result"])
        self.b.save_state()

    def enter(self, x, now):
        sym = x["symbol"]
        try:
            fresh = self.req("/fapi/v1/premiumIndex", {"symbol": sym})
            nft = int(fresh.get("nextFundingTime") or 0) or self.pi.get(sym, {}).get("nft", 0)
        except Exception as ex:  # noqa: BLE001
            log.warning("FLUSH premiumIndex %s: %s", sym, ex)
            nft = self.pi.get(sym, {}).get("nft", 0)
        if not nft or nft <= x["t"]:
            return "skipped: next funding time unknown"
        px = self.price(sym)
        if not px:
            return "skipped: no price"
        ends = exit_by(x["t"], nft, self.c)
        if ends <= now + 60:
            return f"skipped: next settlement {ist(nft / 1000)[11:16]} too close"
        bal = self.book()["balance"]
        if bal <= 0:
            return "skipped: book balance 0"
        entry = px * (1 - self.c["slip"])
        margin, notional, qty = size(bal, entry, self.c)
        imp = BI.book_impact(self.req, sym, "sell", notional)             # a short entry sells into the bids
        entry, imp_in = BI.choose("sell", entry, imp)
        margin, notional, qty = size(bal, entry, self.c)
        BI.record(self.b.state, BOOK, imp_in, now)
        fee_in = notional * self.c["taker_fee"]
        p = {"symbol": sym, "t": x["t"], "interval_h": round((nft - x["t"]) / 3_600_000, 2), "rate": x["rate"],
             "rate_src": x["src"], "ret_4h": x["ret"], "qvol": x.get("qvol", 0), "entry_ts": now, "entry": entry,
             "last": px, "qty": qty, "notional": notional, "margin": margin, "fee_in": fee_in,
             "stop": entry * (1 + self.c["stop_pct"]), "liq": entry * (1 + self.c["liq_pct"]), "nft": nft,
             "exit_by": ends, "funding_paid": 0.0, "imp_in": imp_in, "low": entry, "trail_on": False}
        p["orig_stop"] = p["stop"]
        self.st["pos"].append(p)
        self.b.save_state()
        self.b.event("FLUSH_ENTRY", book=BOOK, symbol=sym, side="short", entry=round(entry, 10), rate=x["rate"],
                     ret_4h=round(x["ret"], 5), notional=round(notional, 2), stop=round(p["stop"], 10),
                     exit_by=datetime.fromtimestamp(ends, IST).isoformat(timespec="seconds"))
        self.b.tg.send(f"FUNDING FLUSH [PAPER] SHORT {sym}\n"
                       f"Funding {x['rate'] * 100:.3f}% ({x['src']}, {p['interval_h']:g}h) at {ist(x['t'] / 1000)[11:16]} IST"
                       f" | 4h {x['ret'] * 100:+.1f}%\n"
                       f"Entry {entry:.6g} | size ${notional:,.0f} (margin ${margin:,.0f} x {self.c['leverage']:g}x)\n"
                       f"Stop {p['stop']:.6g} (+{self.c['stop_pct'] * 100:.0f}%) | exit by {ist(ends)[11:16]} IST "
                       f"(next settlement {ist(nft / 1000)[11:16]})\n{BI.line(imp_in)}\nClose by hand: /ffclose {sym}")
        self.alert(p, now)
        log.info("FLUSH ENTRY SHORT %s @ %.6g qty %.6g notional %.2f exit by %s", sym, entry, qty, notional, ist(ends))
        return "SHORT"

    def alert(self, p, now):
        """the crypto alerts (alerts.py): one alert per entry, through the NSE4 alerts instance. Never raises."""
        try:
            al = getattr(getattr(self.b, "nse4", None), "alerts", None)
            if al is None:
                return
            t = datetime.fromtimestamp(now, IST)
            al.add({"id": f"{t:%Y%m%d-%H%M%S}-{p['symbol']}-FF", "time": t, "bot": "crypto", "strategy": BOOK,
                    "symbol": p["symbol"], "side": "SHORT", "entry": p["entry"], "stop": p["stop"], "target": None,
                    "stop_pct": round(self.c["stop_pct"] * 100, 2), "size": round(p["notional"], 2),
                    "size_note": f"${p['notional']:,.0f} notional (margin {self.c['margin_frac'] * 100:.0f}% x "
                                 f"{self.c['leverage']:g}x); exit by {ist(p['exit_by'])[11:16]} IST",
                    "valid_until": t + timedelta(minutes=10), "valid_move_pct": 1.0, "invalid_above": None,
                    "invalid_below": p["entry"] * 0.99,
                    "watch_until": datetime.fromtimestamp(p["exit_by"], IST), "rank": 1,
                    "detail": f"funding {p['rate'] * 100:.3f}% at {ist(p['t'] / 1000)[11:16]} IST, 4h "
                              f"{p['ret_4h'] * 100:+.1f}%: short the flush, exit by {ist(p['exit_by'])[11:16]} IST"})
        except Exception as ex:  # noqa: BLE001
            log.warning("FLUSH alert %s: %s", p.get("symbol"), ex)

    def check_exits(self, now, minute):
        if not self.st["pos"]:
            return
        # a snapshot younger than the price-check interval: each 5 s check reads prices at most 4 s old
        px_all = self.b.all_prices(max_age=max(1.0, self.c["price_every_s"] - 1))
        for p in list(self.st["pos"]):
            sym = p["symbol"]
            px = px_all.get(sym) or (self.pi.get(sym) or {}).get("mark")
            if px:
                p["last"] = px
            if minute:
                x = self.pi.get(sym) or {}
                if now * 1000 >= p["nft"]:                     # a settlement passed while open: funding was charged
                    rate, _ = self.settled_rate(sym, p["nft"], x.get("rate", 0.0) if x.get("nft", 0) > p["nft"] else 0.0)
                    pay = funding_on_short(p["qty"], x.get("mark") or px or p["entry"], rate)
                    p["funding_paid"] += pay
                    self.st["funding_total"] = round(self.st["funding_total"] + pay, 8)
                    self.book()["balance"] = round(self.book()["balance"] - pay, 8)
                    self.b.tg.send(f"FUNDING FLUSH WARNING: {sym} was open at the {ist(p['nft'] / 1000)[11:16]} IST "
                                   f"settlement: funding paid ${pay:+.4f} (rate {rate * 100:.4f}%). Closing now.")
                    self.b.event("FLUSH_FUNDING_PAID", book=BOOK, symbol=sym, payment=round(pay, 6), rate=rate)
                    self.close(p, now, "SAFETY EXIT", px)
                    continue
                if x.get("nft") and x["nft"] != p["nft"]:
                    p["nft"] = x["nft"]                         # the interval changed: re-time the exit
                    p["exit_by"] = exit_by(p["t"], p["nft"], self.c)
                    p["interval_h"] = round((p["nft"] - p["t"]) / 3_600_000, 2)
                    log.info("FLUSH %s next funding moved to %s: exit by %s", sym, ist(p["nft"] / 1000), ist(p["exit_by"]))
            if not px:
                continue
            self.trail(p, px, now)
            if px >= p["liq"]:
                self.close(p, now, "LIQUIDATED", px)
            elif px >= p["stop"]:
                self.close(p, now, "PROFIT TRAIL" if p.get("trail_on") else "STOP", max(p["stop"], px))
            elif now >= p["nft"] / 1000 - 60:
                self.close(p, now, "SAFETY EXIT", px)
            elif now >= p["exit_by"]:
                why = "TIME EXIT (60 min)" if p["exit_by"] >= p["t"] / 1000 + self.c["hold_s"] - 1 else "PRE-FUNDING EXIT"
                self.close(p, now, why, px)
        self.b.save_state()

    def trail(self, p, px, now):
        """keep the lowest price since entry and move the stop down behind it (never up)"""
        p.setdefault("orig_stop", p["stop"])
        low = min(p.get("low") or p["entry"], px)
        p["low"] = low
        new, on = trail_stop(p["entry"], low, p["stop"], self.c)
        if not on or new >= p["stop"] - 1e-15:
            return
        first = not p.get("trail_on")
        p["stop"], p["trail_on"] = new, True
        self.b.event("FLUSH_TRAIL", book=BOOK, symbol=p["symbol"], lowest=round(low, 10), stop=round(new, 10),
                     locked_pct=round(locked_pct(p), 3))
        if first:
            self.b.tg.send(f"FUNDING FLUSH [PAPER] PROFIT TRAIL ON {p['symbol']}\n"
                           f"Low {low:.6g} is {(1 - low / p['entry']) * 100:.1f}% below the entry {p['entry']:.6g}: stop "
                           f"{p['orig_stop']:.6g} -> {new:.6g} (low +{self.c['trail_gap'] * 100:.0f}%), locks "
                           f"{locked_pct(p):+.2f}% of the price ({locked_pct(p) * self.c['leverage']:+.1f}% of margin). "
                           f"It now only moves down.")
            log.info("FLUSH %s profit trail on: low %.6g stop %.6g", p["symbol"], low, new)
        self.b.save_state()

    def close(self, p, now, reason, px):
        if p not in self.st["pos"]:
            return None
        c = self.c
        imp_out = None
        if reason == "LIQUIDATED":
            exit_px = p["liq"]
            gross, fees = -p["margin"], p["fee_in"]
        else:
            exit_px = px * (1 + c["slip"])
            imp = BI.book_impact(self.req, p["symbol"], "buy", p["qty"] * px)   # a short exit buys from the asks
            exit_px, imp_out = BI.choose("buy", exit_px, imp,
                                         stop=p["stop"] if reason in ("STOP", "PROFIT TRAIL") else None)
            BI.record(self.b.state, BOOK, imp_out, now)
            gross, fees = short_pnl(p["entry"], exit_px, p["qty"], c)
        net = gross - fees                                    # funding (if ever) is already in the balance
        bk = self.book()
        self.st["pos"].remove(p)
        bk["balance"] = round(bk["balance"] + net, 8)
        bk["trades"] = bk.get("trades", 0) + 1
        bk["wins"] = bk.get("wins", 0) + (1 if net - p["funding_paid"] > 0 else 0)
        self.st["fees_total"] = round(self.st["fees_total"] + fees, 8)
        pct = (net - p["funding_paid"]) / p["margin"] * 100 if p["margin"] else 0.0
        row = {"symbol": p["symbol"], "settlement_time_ist": ist(p["t"] / 1000), "interval_h": p["interval_h"],
               "funding_rate": f"{p['rate']:.6f}", "rate_source": p["rate_src"], "ret_4h_pct": f"{p['ret_4h'] * 100:.3f}",
               "quote_volume_24h": f"{p['qvol']:.0f}", "entry_time_ist": ist(p["entry_ts"]),
               "entry_price": f"{p['entry']:.8g}", "qty": f"{p['qty']:.8g}", "notional": f"{p['notional']:.2f}",
               "margin": f"{p['margin']:.2f}", "stop": f"{p['stop']:.8g}", "planned_exit_ist": ist(p["exit_by"]),
               "exit_time_ist": ist(now), "exit_price": f"{exit_px:.8g}", "exit_reason": reason, "fees": f"{fees:.6f}",
               "funding_paid": f"{p['funding_paid']:.6f}", "pnl_usd": f"{net - p['funding_paid']:.4f}",
               "pnl_pct_margin": f"{pct:.3f}", "balance_after": f"{bk['balance']:.4f}",
               "orig_stop": f"{p.get('orig_stop', p['stop']):.8g}", "lowest_price": f"{p.get('low', p['entry']):.8g}",
               "trail": "on" if p.get("trail_on") else "",
               **BI.cols("entry_", p.get("imp_in")), **BI.cols("exit_", imp_out)}
        self.append(row)
        p["imp_out"] = imp_out
        self.trades_csv(p, now, reason, exit_px, gross, fees, net - p["funding_paid"], bk["balance"], pct)
        self.b.event("FLUSH_EXIT", book=BOOK, symbol=p["symbol"], side="short", reason=reason,
                     exit_price=round(exit_px, 10), entry=round(p["entry"], 10), net_pnl_usd=round(net - p["funding_paid"], 4),
                     fees=round(fees, 6), funding_paid=round(p["funding_paid"], 6), balance=round(bk["balance"], 4))
        self.b.tg.send(f"FUNDING FLUSH [PAPER] EXIT {p['symbol']} ({reason})\n"
                       f"Entry {p['entry']:.6g} -> exit {exit_px:.6g} | P&L ${net - p['funding_paid']:+,.2f} "
                       f"({pct:+.2f}% of margin; fees ${fees:.2f}, funding ${p['funding_paid']:+.4f})\n"
                       f"Balance ${bk['balance']:,.2f}"
                       + ("" if reason == "LIQUIDATED" else f"\n{BI.line(imp_out)}"))
        if p["funding_paid"]:
            self.b.tg.send(f"FUNDING FLUSH: funding paid on {p['symbol']} was ${p['funding_paid']:+.4f} (should be 0).")
        log.info("FLUSH EXIT %s (%s) @ %.6g net %.4f balance %.2f", p["symbol"], reason, exit_px, net, bk["balance"])
        self.b.save_state()
        return net

    # ---- logs ----
    def append(self, row):
        path = os.path.join(self.dir, "trades.csv")
        new = not os.path.exists(path)
        if not new:                                   # an older header (before the book-impact columns): rewrite it
            with open(path, newline="") as fh:
                rd = csv.DictReader(fh)
                old, rows = rd.fieldnames or [], list(rd)
            if old != TRADE_COLS:
                with open(path, "w", newline="") as fh:
                    w = csv.DictWriter(fh, fieldnames=TRADE_COLS, extrasaction="ignore")
                    w.writeheader()
                    w.writerows(rows)
        with open(path, "a", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=TRADE_COLS)
            if new:
                w.writeheader()
            w.writerow(row)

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
        vals = {"open_time_ist": datetime.fromtimestamp(p["entry_ts"], IST).strftime("%Y-%m-%d %H:%M IST"),
                "close_time_ist": datetime.fromtimestamp(now, IST).strftime("%Y-%m-%d %H:%M IST"), "mode": "PAPER",
                "symbol": p["symbol"], "side": "SHORT", "contracts": f"{p['qty']:.8g}", "entry": fmt(p["entry"]),
                "stop_loss": fmt(p.get("orig_stop", p["stop"])), "take_profit": "time", "exit_price": fmt(exit_px), "exit_reason": reason,
                "gross_pnl_usd": round(gross, 4), "est_fees_usd": round(fees, 4), "net_pnl_usd": round(net, 4),
                "net_pnl_inr": round(self.b.inr(net), 2), "exit_estimated": True, "strategy": BOOK,
                "book_balance_usd": round(balance, 4), "pnl_pct_margin": round(pct, 3), "strategy_name": BOOK,
                "setup": (f"funding {p['rate'] * 100:.4f}% ({p['rate_src']}) at {ist(p['t'] / 1000)} IST, interval "
                          f"{p['interval_h']:g}h | 4h {p['ret_4h'] * 100:+.2f}% | 24h vol ${p['qvol'] / 1e6:,.0f}M | "
                          f"notional ${p['notional']:,.2f}, margin ${p['margin']:,.2f} | planned exit {ist(p['exit_by'])} "
                          f"IST | final stop {p['stop']:.8g}" + (f" (profit trail from low {p.get('low'):.8g})"
                                                                 if p.get("trail_on") else "") +
                          f" | funding paid ${p['funding_paid']:.4f} | book impact entry: {BI.text(p.get('imp_in'))}; "
                          f"exit: {BI.text(p.get('imp_out')) or 'none (liquidated)'}")}
        with open(path, "a", newline="") as fh:
            csv.writer(fh).writerow([vals.get(k, "") for k in head])

    # ---- commands ----
    def command(self, text):
        parts = text.split()
        if parts[0].lower().split("@")[0] == "/ff":
            return "\n".join(self.status_lines())
        if len(parts) < 2:
            return "Usage: /ffclose SYMBOL (e.g. /ffclose DOGEUSDT) or /ffclose all"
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
            net = self.close(p, now, "MANUAL CLOSE", px)
            out.append(f"{p['symbol']} closed (paper), P&L ${net:+,.2f}")
        return "\n".join(out)

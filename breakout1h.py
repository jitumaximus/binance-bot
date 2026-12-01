"""
1H BREAKOUT (LONG BOOK) / 1H BREAKDOWN (SHORT BOOK) - 29 Nov 2026. PAPER ONLY (refuses live, like rsi1h.py). Started by
bot.py when BO1H_ENABLED=1 (default) in paper mode on EXCHANGE=binance. Trades inside the two shared $100 books with
4H RETRACE LONG / SHORT (retrace4h.py): 15x isolated, one trade per book (a second only for an impact-capped entry's
leftover), a coin held once, simultaneous signals of a book highest 24h quote volume first (bot.py runs both
strategies' signals together).

UNIVERSE  every TRADING USDT perpetual with 24h quote volume >= $500k (the 4H RETRACE universe). 1H candles are UTC
          hours; all hours, all days.
RANGE     three consecutive closed 1H candles whose BODIES (open/close; wicks ignored) all overlap (highest body bottom
          <= lowest body top), fit a zone <= BO1H_ZONE_PCT (0.6%: (highest top - lowest bottom) / lowest bottom), are
          similar (biggest <= BO1H_SIZE_RATIO 1.4 x smallest) and real (each >= BO1H_MIN_BODY_PCT 0.15% of price).
          Zone top / bottom = highest body top / lowest body bottom; MIDDLE LINE = their average. Checked at each 1H
          close (+8 s) on the three candles that just closed (no late pick-up after a restart). One active range per
          coin. Every later 1H candle whose body stays inside the zone extends it (zone and middle line unchanged).
          Expires BO1H_EXPIRE_H (24 h) after the 3rd candle closed (1H_EXPIRE).
BREAK     after each 5m close (+8 s): the first 5m candle that CLOSES above the zone top -> LONG (1H BREAKOUT), below
          the bottom -> SHORT (1H BREAKDOWN). Not if that candle is an inverted hammer (long: upper wick >= 2 x body) /
          a hammer (short: lower wick >= 2 x body): the setup is cancelled (1H_SKIP). A break seen only on an older
          candle (fetch failed, bot down) cancels the setup: no late entry. A range ends at its first break.
ENTRY     at the break candle's close: level = that close, only within ENTRY_LEVEL_CAP_PCT (0.1%) of it (last price and
          best ask / bid; the IOC limit is the band edge), through the executor (capped IOC children 1 tick apart, one
          retry). Book full / bot paused / price further: 1H_SKIP, never entered later.
STOP      exit at market on a 5m CLOSE below the middle line (long) / above it (short) (MID_CLOSE), or the HARD_STOP_PCT
          (2%) hard stop intrabar (1-minute candles). 1R = 2%: breakeven at 1R, from 3R the stop trails in whole R
          1R behind. No target.
LOG       events 1H_RANGE (formed / extended), 1H_BREAK, 1H_SKIP, 1H_EXPIRE; candidates.csv rows (taken yes / no).
"""
import csv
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
P1H, P5M = 3600, 300
LONG_BOOK, SHORT_BOOK = X.SHARED_LONG, X.SHARED_SHORT   # retired 1 Dec 2026 (BO1H_ENABLED=0): re-create before testing
BOOKS = (LONG_BOOK, SHORT_BOOK)
STRATS = {"long": "1H BREAKOUT", "short": "1H BREAKDOWN"}
N_1H = 6                   # 1H candles fetched per symbol and hour (the 3 for a new range + spare)
N_5M = 98                  # 5m candles per symbol (limit < 100: weight 1); covers 8 h of missed checks


def book_of(side):
    return LONG_BOOK if side == "long" else SHORT_BOOK


def strat_of(side):
    return STRATS[side]


def load_cfg(env=None):
    e = os.environ if env is None else env
    c = R.load_cfg(env)

    def f(k, d):
        try:
            return float(e.get(k, d))
        except (TypeError, ValueError):
            return float(d)
    c.update(enabled=str(e.get("BO1H_ENABLED", "1")).strip().lower() in ("1", "true", "yes", "on"),
             zone_pct=f("BO1H_ZONE_PCT", 0.006), size_ratio=f("BO1H_SIZE_RATIO", 1.4),
             min_body_pct=f("BO1H_MIN_BODY_PCT", 0.0015), expire_h=f("BO1H_EXPIRE_H", 24),
             wick_x=f("BO1H_WICK_X", 2), check_delay=f("BO1H_CHECK_DELAY_SEC", 8),
             fetch_workers=int(f("BO1H_FETCH_WORKERS", 4)), be_r=f("BO1H_BE_R", 1),
             trail_start_r=f("BO1H_TRAIL_START_R", 3))
    return X.shared_cfg(c, f)


# ---------------- pure rules (unit-tested) ----------------
def body(c):
    return min(c["open"], c["close"]), max(c["open"], c["close"])


def range_of(c3, zone_pct=0.006, size_ratio=1.4, min_body_pct=0.0015):
    """Three closed 1H candles -> the range (zone_top, zone_bottom, mid, ...) or None."""
    if len(c3) != 3:
        return None
    bots, tops = zip(*(body(x) for x in c3))
    sizes = [t - b for b, t in zip(bots, tops)]
    zb, zt = min(bots), max(tops)
    if max(bots) > min(tops) + 1e-12 or zb <= 0:
        return None                                              # bodies do not all overlap
    if (zt - zb) / zb > zone_pct + 1e-12:
        return None                                              # zone too wide
    if any(s / x["close"] < min_body_pct - 1e-12 for s, x in zip(sizes, c3)):
        return None                                              # a doji / too small a body
    if max(sizes) > size_ratio * min(sizes) + 1e-12:
        return None                                              # bodies not similar
    return {"zone_top": zt, "zone_bottom": zb, "mid": (zt + zb) / 2, "zone_pct": (zt - zb) / zb * 100,
            "candles": [{"time": x["time"], "open": x["open"], "close": x["close"]} for x in c3],
            "bodies_pct": [round(s / x["close"] * 100, 3) for s, x in zip(sizes, c3)]}


def inside(c, r):
    b, t = body(c)
    return b >= r["zone_bottom"] * (1 - 1e-12) and t <= r["zone_top"] * (1 + 1e-12)


def break_side(c, r):
    return "long" if c["close"] > r["zone_top"] else "short" if c["close"] < r["zone_bottom"] else None


def bad_wick(c, side, wick_x=2.0):
    """Breakout candle that is an inverted hammer (upper wick >= wick_x x body) / breakdown candle that is a hammer."""
    b, t = body(c)
    wick = (c["high"] - t) if side == "long" else (b - c["low"])
    return wick >= wick_x * (t - b) - 1e-12


def mid_close(close, mid, side):
    return close < mid if side == "long" else close > mid


def hm(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%H:%M")


def ist(ts):
    return datetime.fromtimestamp(ts, IST).strftime("%Y-%m-%d %H:%M")


def range_text(r):
    c = r["candles"]
    return (f"range {len(c)} x 1H {hm(c[0]['time'])}-{hm(c[-1]['time'] + P1H)} IST, bodies "
            f"{'/'.join(format(x, '.2f') for x in r['bodies_pct'])}%, zone {r['zone_bottom']:g}-{r['zone_top']:g} "
            f"({r['zone_pct']:.2f}%), mid {r['mid']:g}")


class Bo1h:
    def __init__(self, bot, cfg=None):
        self.b, self.c = bot, cfg or load_cfg()
        self.st = bot.state.setdefault("bo1h", {})
        for k, v in (("ranges", {}), ("last_hour", 0), ("last_bar", 0), ("universe", 0)):
            self.st.setdefault(k, v)
        self.own_prods, self.own_prods_ts = {}, 0.0
        self.hjob = self.mjob = None
        self.hpool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="bo1h-1h")
        self.mpool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="bo1h-5m")
        self.exit_bar, self.exit_done = 0, set()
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
        return (f"\n1H BREAKOUT (LONG BOOK) / 1H BREAKDOWN (SHORT BOOK) [PAPER]: ON, {c['leverage']:g}x | 3 x 1H "
                f"bodies overlapping in <= {c['zone_pct'] * 100:g}%, similar (<= {c['size_ratio']:g}x), each >= "
                f"{c['min_body_pct'] * 100:g}%; entry on a 5m close beyond the zone (no {c['wick_x']:g}x-wick hammer), "
                f"within {c['level_cap'] * 100:g}% | exit on a 5m close beyond the middle line or the "
                f"{c['hard_stop'] * 100:g}% hard stop; BE {c['be_r']:g}R, trail from {c['trail_start_r']:g}R")

    def prods(self):
        x = getattr(self.b, "retrace", None)
        if x is not None:
            p = x.prods()
            if p:
                return p
        if not self.own_prods or time.time() - self.own_prods_ts > 3600:
            try:
                self.own_prods = R.Rsi1h.universe(self)
                self.own_prods_ts = time.time()
            except Exception:  # noqa: BLE001
                log.exception("1H BREAKOUT universe load failed")
        return self.own_prods

    def has_room(self, side):
        book = book_of(side)
        return (len(self.b.book_trades(book)) < self.c["max_open"]
                and R.avail_margin(self.b, book, self.c["min_trade_margin"])[1] is None)

    def ev(self, kind, side=None, **kw):
        """Events carry the book and the strategy; a range feeds both books."""
        if side:
            self.b.event(kind, book=book_of(side), strategy=strat_of(side), side=side, **kw)
        else:
            self.b.event(kind, book=f"{LONG_BOOK} / {SHORT_BOOK}", strategy=f"{STRATS['long']} / {STRATS['short']}",
                         **kw)

    # ---- schedule ----
    def tick(self, now, defer=False):
        sigs = []
        hour = int(now) // P1H * P1H
        if hour != self.st["last_hour"] and now >= hour + self.c["check_delay"] and self.hjob is None:
            prods = self.prods()
            if prods:
                self.hjob = (hour, self.hpool.submit(self.fetch_1h, sorted(prods), hour))
        if self.hjob is not None and self.hjob[1].done():
            h, fut = self.hjob
            self.hjob = None
            try:
                self.on_hour(now, h, fut.result())
            except Exception:  # noqa: BLE001
                log.exception("1H BREAKOUT hourly scan failed")
        bar = int(now) // P5M * P5M
        if bar != self.st["last_bar"] and now >= bar + self.c["check_delay"]:
            if now <= bar + 90 and now - getattr(self, "_exit_try", 0) >= 2:
                self._exit_try = now
                try:
                    self.check_mid_exits(now, bar)          # open trades first, synchronously (a few symbols)
                except Exception:  # noqa: BLE001
                    log.exception("1H BREAKOUT MID_CLOSE check failed")
            if self.mjob is None:
                syms = sorted(self.st["ranges"])
                self.mjob = (bar, self.mpool.submit(self.fetch_5m, syms, bar))
        if self.mjob is not None and self.mjob[1].done():
            bar_j, fut = self.mjob
            self.mjob = None
            try:
                sigs = self.on_5m(now, bar_j, fut.result())
            except Exception:  # noqa: BLE001
                log.exception("1H BREAKOUT 5m check failed")
        self.expire(now)
        if defer:
            return sigs
        for _, run in sorted(sigs, key=lambda s: -s[0]):
            run()
        if sigs:
            self.b.save_state()
        return []

    def fetch(self, syms, res, count, end, period, workers):
        """Worker thread: closed candles per symbol, only when the last one (ending at `end`) is in."""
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
                return sym, cand, None
            return sym, None, err
        out, errors = {}, 0
        with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
            for sym, cand, err in ex.map(one, syms):
                if cand is None:
                    errors += 1
                else:
                    out[sym] = cand
        return {"res": out, "errors": errors, "n": len(syms)}

    def fetch_1h(self, syms, hour):
        return self.fetch(syms, "1h", N_1H, hour, P1H, self.c["fetch_workers"])

    def fetch_5m(self, syms, bar):
        return self.fetch(syms, "5m", N_5M, bar, P5M, self.c["fetch_workers"])

    # ---- hourly: ranges formed / extended ----
    def on_hour(self, now, hour, job):
        c, ranges = self.c, self.st["ranges"]
        n_new = n_ext = 0
        vol = {s: (p or {}).get("vol24h") for s, p in (self.prods() or {}).items()}
        for sym, cand in job["res"].items():
            r = ranges.get(sym)
            if r:
                for x in cand:
                    if x["time"] <= r["last_1h"]:
                        continue
                    r["last_1h"] = x["time"]
                    if inside(x, r) and x["time"] + P1H < r["expires"]:
                        r["candles"].append({"time": x["time"], "open": x["open"], "close": x["close"]})
                        n_ext += 1
                        self.ev("1H_RANGE", symbol=sym, status="extended", candles=len(r["candles"]),
                                candle=ist(x["time"]), zone_top=r["zone_top"], zone_bottom=r["zone_bottom"],
                                mid=r["mid"], body_pct=round((body(x)[1] - body(x)[0]) / x["close"] * 100, 3))
                    # a body outside the zone: the 5m check sees its close beyond the zone as the break
                continue
            c3 = cand[-3:]
            if len(c3) < 3 or c3[-1]["time"] != hour - P1H:
                continue
            rg = range_of(c3, c["zone_pct"], c["size_ratio"], c["min_body_pct"])
            if not rg:
                continue
            rg.update(symbol=sym, formed_at=hour, expires=hour + int(c["expire_h"] * 3600), last_1h=c3[-1]["time"],
                      checked_to=hour, vol24h=vol.get(sym))
            ranges[sym] = rg
            n_new += 1
            self.ev("1H_RANGE", symbol=sym, status="formed",
                    candles=[ist(x["time"]) for x in c3], zone_top=rg["zone_top"], zone_bottom=rg["zone_bottom"],
                    mid=rg["mid"], zone_pct=round(rg["zone_pct"], 3), bodies_pct=rg["bodies_pct"],
                    expires=ist(rg["expires"]))
        self.st.update(last_hour=hour, universe=job["n"])
        self.b.save_state()
        log.info("1H BREAKOUT %s close: %d symbols (%d errors) | ranges %d new, %d extended, %d active",
                 hm(hour), job["n"], job["errors"], n_new, n_ext, len(ranges))

    def expire(self, now):
        gone = [s for s, r in self.st["ranges"].items() if now >= r["expires"]]
        for s in gone:
            r = self.st["ranges"].pop(s)
            self.ev("1H_EXPIRE", symbol=s, zone_top=r["zone_top"], zone_bottom=r["zone_bottom"], mid=r["mid"],
                    reason=f"no break within {self.c['expire_h']:g}h of the 3rd candle")
        if gone:
            self.b.save_state()

    # ---- every 5m close: breaks ----
    def on_5m(self, now, bar, job):
        sigs, ranges = [], self.st["ranges"]
        for sym, cand in job["res"].items():
            r = ranges.get(sym)
            if not r:
                continue
            start = max(r["checked_to"], r["formed_at"])
            for x in cand:
                if x["time"] < start:
                    continue
                side = break_side(x, r)
                if not side:
                    continue
                ranges.pop(sym, None)                   # a range ends at its first break
                where = "above" if side == "long" else "below"
                if x["time"] != bar - P5M:
                    self.skip(sym, side, r, x, now, f"5m {hm(x['time'] + P5M)} closed {x['close']:g} {where} the zone "
                              f"before it was watched: no late entry", "not watched")
                elif bad_wick(x, side, self.c["wick_x"]):
                    name = "inverted hammer" if side == "long" else "hammer"
                    self.skip(sym, side, r, x, now, f"{name}: the break candle's {'upper' if side == 'long' else 'lower'}"
                              f" wick is >= {self.c['wick_x']:g}x its body", name)
                else:
                    self.ev("1H_BREAK", side=side, symbol=sym, close=x["close"], candle=ist(x["time"] + P5M),
                            zone_top=r["zone_top"], zone_bottom=r["zone_bottom"], mid=r["mid"])
                    sigs.append((r.get("vol24h") or 0, (lambda sym=sym, side=side, r=r, x=x: self.try_enter(sym, side, r, x, now))))
                break
            else:
                r["checked_to"] = bar
        self.st["last_bar"] = bar
        self.b.save_state()
        return sigs

    def skip(self, sym, side, r, x, now, reason, short, cand=None):
        self.ev("1H_SKIP", side=side, symbol=sym, reason=reason, level=x["close"] if x else None,
                zone_top=r["zone_top"], zone_bottom=r["zone_bottom"], mid=r["mid"],
                **({"price": cand["ltp"], "distance_pct": round(R.dist_pct(cand["ltp"], x["close"]), 4)}
                   if cand and cand.get("ltp") and x else {}))
        self.candidate(sym, side, r, x, now, False, short, cand)

    def try_enter(self, sym, side, r, x, now):
        cand = {"ltp": None}
        why = self.enter(sym, side, r, x, now, cand)
        if why:
            self.skip(sym, side, r, x, now, why[0], why[1], cand)
        else:
            self.candidate(sym, side, r, x, now, True, "", cand)

    def enter(self, sym, side, r, x, now, cand):
        """Returns None when entered, else (reason, short reason)."""
        c, b = self.c, self.b
        BOOK, level = book_of(side), x["close"]
        try:
            cand["ltp"] = b.all_prices().get(sym) or None
        except Exception:  # noqa: BLE001
            pass
        if b.state.get("paused"):
            return R.LATE_PAUSED, "paused"
        if not self.has_room(side):
            return R.LATE_FULL, "book full"
        p = self.prods().get(sym)
        if p is None:
            return "not in the universe any more", "not in universe"
        held = [n for n, t in b.open_trades() if t["product_id"] == p["id"]]
        if held:
            return f"this coin is already held by {held[0]}", "already held"
        band = R.entry_band(side, level, c["level_cap"], both=True)
        ltp = cand["ltp"]
        if ltp and not R.in_band(ltp, band):
            return R.late_cap(ltp, level, band), "past the cap"
        avail, why = R.avail_margin(b, BOOK, c["min_trade_margin"])
        if why:
            return why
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
        stop = R.hard_stop_for(side, entry, tick, c["hard_stop"])
        liq = R.liq_price(side, entry, lev, c["mmr"])
        liq_pct = abs(liq - entry) / entry
        cand.update(level=level, entry_cap=cap, stop_used=stop, hard_stop=stop, liq_price=R.round_tick(liq, tick, "nearest"),
                    stop_pct=abs(entry - stop) / entry * 100)
        if liq_pct <= c["hard_stop"] + b.cfg.get("entry_slip_cap_pct", 0.001):
            return f"liquidation {liq:g} ({liq_pct * 100:.2f}%) is not beyond the stop {stop:g}", "liquidation before stop"
        equity = b.book(BOOK)["balance"]
        free = avail
        impact = R.impact_limit(lv, p["cv"], c["max_impact"])
        n, info = R.size_for(free, lev, entry, p["cv"], p["min_notional"], impact)
        cand.update(free_margin=round(free, 4), target_qty=info.get("target_qty"), impact_qty=info.get("impact_qty"))
        if n < 1:
            return f"size: {info.get('skip')}", info.get("short", "size (min notional)")
        need = c["min_trade_margin"] * equity
        if info["margin"] < need:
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
        stop = R.hard_stop_for(side, entry, tick, c["hard_stop"])
        rr = entry * c["hard_stop"]
        liq = R.round_tick(R.liq_price(side, entry, lev, c["mmr"]), tick, "nearest")
        loss_usd, loss_pct = R.loss_if_stopped(side, qty, entry, stop, b.cfg["fee_pct_per_side"], equity)
        cand.update(stop_used=stop, hard_stop=stop, liq_price=liq, loss_pct_if_stopped=round(loss_pct, 2),
                    r_pct=round(c["hard_stop"] * 100, 3))
        info.update(notional=qty * entry, risk_usd=qty * abs(entry - stop), margin=qty * entry / lev)
        xe = tx["exec"]
        where, back = ("above", "below") if side == "long" else ("below", "above")
        detail = (f"{range_text(r)} | 5m close {level:g} {where} the zone {hm(x['time'] + P5M)} | exit on a 5m close "
                  f"{back} {r['mid']:g} or hard stop {c['hard_stop'] * 100:g}%"
                  f" | fill {qty:g}/{xe['qty_intended']:g} @ {entry:g} (ref {xe['entry_ref']:g}, cap {xe['entry_cap']:g}, "
                  f"{xe['entry_children']} IOC, slippage {xe['entry_slip_pct']:+.3f}% = ${xe['entry_slip_usd']:.4f}"
                  + (", price-impact limit" if xe["liq_capped"] == "yes" else "") + ")"
                  f" | size: target {info['target_qty']:g} (free ${free:.2f} x {lev:g}), impact limit "
                  f"{info['impact_qty']:g} | liq {liq:g}, loss if stopped ${loss_usd:.2f} = {loss_pct:.1f}% of the book")
        t = {"mode": b.cfg["mode"], "book": BOOK, "side": side, "symbol": sym, "product_id": p["id"],
             "contracts": n, "cv": p["cv"], "tick": tick, "entry": entry, "stop": stop, "tp": None,
             "signal_close": level, "rsi": None, "strategy": "bo1h", "strategy_name": strat_of(side),
             "extra": {"detail": detail, "mid": r["mid"], "zone_top": r["zone_top"], "zone_bottom": r["zone_bottom"],
                       "level": level, "cap": cap, "r": rr, "last_price": cand.get("ltp") or level,
                       "target_qty": info["target_qty"], "impact_qty": info["impact_qty"],
                       "size_binding": info["binding"], "free_margin": round(free, 4)},
             "ob": None, "setup_time": x["time"], "opened_ts": int(now), "last_checked": int(now),
             "equity": equity, "protected": None, "stop_source": "hard", "exec": tx["exec"],
             "leverage": lev, "margin": info["margin"], "hard_stop": stop, "liq_price": liq,
             "loss_if_stopped_usd": round(loss_usd, 4), "loss_if_stopped_pct": round(loss_pct, 2),
             "trail": True, "trail_r": 0, "stop_set": True, "touch_close": 0, "tc_low": entry, "tc_high": entry,
             "be_r": c["be_r"], "trail_start_r": c["trail_start_r"], "mid_stop": r["mid"]}
        R.record_leftover(b.book(BOOK), xe["liq_capped"], free, info["margin"], sym, now)
        b.finish_entry(t, info, now)
        t["risk0"] = rr                    # 1R = 2% of the entry (the stop rounds to the tick)
        b.save_state()
        return None

    # ---- exits: a 5m close beyond the middle line ----
    def trades(self):
        return [t for bk in BOOKS for t in self.b.book_trades(bk) if t.get("strategy") == "bo1h"]

    def check_mid_exits(self, now, bar):
        if self.exit_bar != bar:
            self.exit_bar, self.exit_done = bar, set()
        for t in self.trades():
            tid = (t["symbol"], t.get("opened_ts"))
            if tid in self.exit_done or t.get("pending_exit"):
                continue
            try:
                cand = self.b.data.candles(t["symbol"], "5m", 3, bar + 1)
            except Exception as ex:  # noqa: BLE001
                log.warning("1H BREAKOUT exit check %s: %s", t["symbol"], ex)
                continue
            cand = [x for x in cand if x["time"] + P5M <= bar]
            if not cand or cand[-1]["time"] != bar - P5M:
                continue                            # candle not in yet: retried every 2 s until 90 s after the close
            self.exit_done.add(tid)
            last = cand[-1]
            if last["time"] + P5M <= (t.get("opened_ts") or 0):
                continue                            # the trade opened after this candle closed
            mid = t.get("mid_stop") or (t.get("extra") or {}).get("mid")
            if mid is None or not mid_close(last["close"], mid, t["side"]):
                continue
            px = self.b.last_price(t["symbol"])
            t.setdefault("extra", {})["mid_exit"] = (f"5m {hm(last['time'] + P5M)} closed {last['close']:g} "
                                                     f"{'below' if t['side'] == 'long' else 'above'} the middle line {mid:g}")
            self.b.close_trade(t, {"reason": "MID_CLOSE", "price": px, "ts": int(now), "estimated": True})

    # ---- candidates.csv ----
    def candidate(self, sym, side, r, x, now, taken, reason, cand=None):
        try:
            cand = cand or {}
            ltp, level = cand.get("ltp"), (x or {}).get("close")
            row = {"time": datetime.fromtimestamp(now, IST).strftime("%Y-%m-%d %H:%M:%S"), "bot": "binance-bot",
                   "book": book_of(side), "strategy": strat_of(side), "symbol": sym, "side": side.upper(),
                   "check": "5m close beyond the 1H zone", "taken": "yes" if taken else "no", "reason": reason,
                   "range_low": r["zone_bottom"], "range_high": r["zone_top"], "level": level, "ltp": ltp,
                   "distance_pct": round(R.dist_pct(ltp, level), 4) if ltp and level else None,
                   "candle_open": (x or {}).get("open"), "ref_time": ist(r["candles"][0]["time"]),
                   "ref_price": r["mid"], "gap_pct": round(r["zone_pct"], 4),
                   "candle_colour": ("green" if x["close"] > x["open"] else "red") if x else None,
                   "stop_used": cand.get("stop_used"),
                   "stop_pct": round(cand["stop_pct"], 3) if cand.get("stop_pct") is not None else None,
                   "size": cand.get("size"), "vol24h_usdt": round(r["vol24h"]) if r.get("vol24h") else None,
                   "rank_by": "volume", "r_pct": cand.get("r_pct")}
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
            log.warning("candidates.csv (1H BREAKOUT): %s", ex)

    def status_lines(self):
        rs = sorted(self.st["ranges"].values(), key=lambda r: -(r.get("vol24h") or 0))
        return ([f"1H BREAKOUT / 1H BREAKDOWN: {len(rs)} active 1H ranges"
                 + (f" | last 1H check {hm(self.st['last_hour'])}" if self.st["last_hour"] else "")]
                + [f"  {r['symbol']} zone {r['zone_bottom']:g}-{r['zone_top']:g}, mid {r['mid']:g}, "
                   f"{len(r['candles'])} candles, until {hm(r['expires'])}" for r in rs[:6]])

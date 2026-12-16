"""16 Dec 2026: 4H BREADTH BREAKOUT (breadth4h.py). Indicators, the signal (candle c excluded from the 20), the gate,
the monthly universe, sizing with trades already open, the half exit, the trail that never loosens, the circuit breaker,
funding, a late check, a restart with open trades, the full check -> entry -> exit path and the logs. No network."""
import csv
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import breadth4h as B  # noqa: E402

H4 = B.H4
CLOSE = 1_797_408_000                  # a 4h close, 16 Dec 2026 08:00 UTC (13:30 IST)
C = B.load_cfg({})


def series(n=260, start=100.0, step=0.0, t_end=CLOSE - H4, rng=1.0):
    """n closed 4h candles ending with the candle that opens at t_end"""
    out, px = [], start
    for i in range(n):
        t = t_end - (n - 1 - i) * H4
        o = px
        px = px + step
        out.append({"t": t, "o": o, "h": max(o, px) + rng / 2, "l": min(o, px) - rng / 2, "c": px, "qv": 1e7})
    return out


def breakout(n=260, up=True):
    """flat for a long time, then a wide candle closing beyond the 20-candle range (and the EMA), ATR rising"""
    cs = series(n, 100.0, 0.0)
    last = cs[-1]
    if up:
        last.update(o=100.0, h=106.0, l=99.8, c=105.5)
    else:
        last.update(o=100.0, h=100.2, l=94.0, c=94.5)
    return cs


class FakeData:
    def __init__(self):
        self.kl, self.qv, self.pi, self.fr, self.info, self.d1 = {}, {}, {}, {}, [], {}

    def request(self, method, path, params=None):
        p = params or {}
        if path == "/fapi/v1/ticker/24hr":
            return [{"symbol": s, "quoteVolume": str(v)} for s, v in self.qv.items()]
        if path == "/fapi/v1/klines":
            if p.get("interval") == "1d":
                return self.d1.get(p["symbol"], [])
            return [[k["t"] * 1000, str(k["o"]), str(k["h"]), str(k["l"]), str(k["c"]), "0", 0, str(k.get("qv", 0))]
                    for k in self.kl.get(p["symbol"], [])]
        if path == "/fapi/v1/premiumIndex":
            return {"symbol": p["symbol"], "nextFundingTime": self.pi.get(p["symbol"], 0)}
        if path == "/fapi/v1/fundingRate":
            r = self.fr.get(p["symbol"])
            return [] if r is None else [{"symbol": p["symbol"], "fundingTime": r[0], "fundingRate": str(r[1]),
                                          "markPrice": str(r[2])}]
        if path == "/fapi/v1/exchangeInfo":
            return {"symbols": [{"symbol": s, "baseAsset": s[:-4], "contractType": "PERPETUAL", "quoteAsset": "USDT",
                                 "status": "TRADING", "underlyingType": u} for s, u in self.info]}
        raise AssertionError(path)


class FakeBot:
    def __init__(self):
        import bot
        self.cfg = {"data_dir": tempfile.mkdtemp()}
        self.state = {"books": {}}
        self.data = FakeData()
        self.sent, self.events, self.px = [], [], {}
        self.new_book = bot.Bot.new_book
        self.tg = type("T", (), {"send": lambda _s, m: self.sent.append(m)})()
        self.trades_file = os.path.join(self.cfg["data_dir"], "trades.csv")
        with open(self.trades_file, "w") as fh:
            fh.write("open_time_ist,close_time_ist,mode,symbol,side,contracts,entry,stop_loss,take_profit,exit_price,"
                     "exit_reason,gross_pnl_usd,est_fees_usd,net_pnl_usd,net_pnl_inr,strategy,book_balance_usd,setup\n")

    def event(self, typ, **kw):
        self.events.append((typ, kw))

    def save_state(self):
        pass

    def all_prices(self, max_age=2.0):
        return self.px

    def inr(self, usd):
        return usd * 85


def make(n_coins=8, longs=2, shorts=0):
    """a book with a universe of n_coins; the first `longs` break out up, the next `shorts` down"""
    b = FakeBot()
    x = B.Breadth(b, B.load_cfg({}))
    x.retry_wait = 0
    x.ensure_books()
    syms = [f"C{i}USDT" for i in range(n_coins)]
    x.st["universe"] = {"month": "2026-12", "symbols": syms}
    for i, s in enumerate(syms):
        b.data.kl[s] = breakout(up=True) if i < longs else breakout(up=False) if i < longs + shorts else series()
        b.data.qv[s] = 100e6 - i * 1e6
        b.px[s] = b.data.kl[s][-1]["c"]
    return b, x, syms


class Rules(unittest.TestCase):
    def test_signal_candle_excluded_from_the_20(self):
        cs = breakout()
        side, info = B.signal(cs, C)
        self.assertEqual(side, "LONG")
        self.assertAlmostEqual(info["hh"], 100.5)              # the 20 before c, not c's own high 106
        cs[-1]["c"] = 100.4                                    # not above the previous 20 highs
        self.assertIsNone(B.signal(cs, C)[0])

    def test_short_mirror_and_atr_rules(self):
        self.assertEqual(B.signal(breakout(up=False), C)[0], "SHORT")
        cs = breakout()
        cs[-1].update(h=100.6, l=100.4, c=100.55)              # a narrow candle: ATR falls
        self.assertIsNone(B.signal(cs, C)[0])

    def test_needs_200_candles(self):
        self.assertIsNone(B.signal(breakout(n=199), C)[0])
        self.assertEqual(B.signal(breakout(n=200), C)[0], "LONG")

    def test_ema_and_wilder(self):
        self.assertEqual(B.ema([1, 2, 3], 3), [1, 1.5, 2.25])
        cs = [{"h": 2, "l": 1, "c": 1.5}] * 3 + [{"h": 4, "l": 1.5, "c": 3}]
        a = B.atr_wilder(cs, 3)
        self.assertEqual(a[:2], [None, None])
        self.assertAlmostEqual(a[2], 1.0)
        self.assertAlmostEqual(a[3], (1.0 * 2 + 2.5) / 3)

    def test_gate(self):
        g = B.gate(10, 2, 40, 0.25)
        self.assertTrue(g["LONG"])
        self.assertFalse(g["SHORT"])
        self.assertFalse(B.gate(9, 0, 40)["LONG"])
        self.assertFalse(B.gate(0, 0, 0)["LONG"])

    def test_universe_30_days_before_the_1st(self):
        ms = B.month_start(CLOSE)
        days = {"A": {ms - 86400: 10.0, ms: 999.0}, "B": {ms - 86400 * 31: 999.0, ms - 86400: 5.0},
                "C": {ms - 86400 * 30: 7.0}}
        self.assertEqual(B.top_by_volume(days, ms, 2, 30), ["A", "C"])

    def test_risk_split_with_trades_open(self):
        # equity 1000, 2 new signals, open risk 15: min(7.5, (22.5 - 15) / 2 = 3.75) = 3.75
        (qty, notional, margin, risk), _ = B.sizing(1000, 100, 2, 2, 15, 0, C)
        self.assertAlmostEqual(risk, 3.75)
        self.assertAlmostEqual(qty, 3.75 / 2)
        self.assertAlmostEqual(margin, notional / 5)
        self.assertIsNone(B.sizing(1000, 100, 2, 1, 22.5, 0, C)[0])
        # caps: tiny D -> notional limited to 4x equity, then 3x in total
        (_, n1, _, _), _ = B.sizing(1000, 100, 0.01, 1, 0, 0, C)
        self.assertAlmostEqual(n1, 3000)
        (_, n2, _, _), _ = B.sizing(1000, 100, 0.01, 1, 0, 2500, C)
        self.assertAlmostEqual(n2, 500)

    def test_trail_never_loosens(self):
        cs = series(20)
        self.assertEqual(B.trail("LONG", 99.6, cs, 10), 99.6)          # lows 99.5 < stop: keep
        self.assertEqual(B.trail("LONG", 90.0, cs, 10), 99.5)
        self.assertEqual(B.trail("SHORT", 100.4, cs, 10), 100.4)
        self.assertEqual(B.trail("SHORT", 110.0, cs, 10), 100.5)

    def test_fills_and_funding(self):
        self.assertAlmostEqual(B.stop_fill("LONG", 95, 94, 0.0005), 94 * 0.9995)
        self.assertAlmostEqual(B.stop_fill("SHORT", 105, 104, 0.0005), 105 * 1.0005)
        self.assertAlmostEqual(B.funding_payment("LONG", 2, 100, 0.0001), 0.02)
        self.assertAlmostEqual(B.funding_payment("SHORT", 2, 100, 0.0001), -0.02)
        self.assertAlmostEqual(B.liq_price("LONG", 100), 80.5)

    def test_breaker(self):
        now = CLOSE
        hit, hi = B.breaker_hit([[now - 3600, 1000.0], [now - 2 * 86400, 2000.0]], 959.0, now)
        self.assertTrue(hit)
        self.assertEqual(hi, 1000.0)
        self.assertFalse(B.breaker_hit([[now - 3600, 1000.0]], 961.0, now)[0])


class Book(unittest.TestCase):
    def test_check_gate_entry_and_logs(self):
        b, x, syms = make(n_coins=8, longs=2)                  # 2 of 8 = 25%: passes
        x.check(CLOSE + 15, CLOSE)
        self.assertEqual([p["symbol"] for p in x.st["pos"]], ["C0USDT", "C1USDT"])   # highest volume first
        p = x.st["pos"][0]
        self.assertEqual(p["side"], "LONG")
        self.assertAlmostEqual(p["D"], 1.5 * p["atr"])
        self.assertAlmostEqual(p["entry"], 105.5 * 1.0005)
        # risk: min(7.5, 22.5 / 2) = 7.5 each
        self.assertAlmostEqual(p["risk"], 7.5, places=6)
        self.assertIn("gate passed LONG", " ".join(b.sent))
        self.assertEqual([e[0] for e in b.events], ["BREADTH_ENTRY", "BREADTH_ENTRY"])
        rows = list(csv.DictReader(open(os.path.join(x.dir, "checks.csv"))))
        self.assertEqual((rows[0]["eligible"], rows[0]["long"], rows[0]["gate"]), ("8", "2", "LONG"))
        sig = list(csv.DictReader(open(os.path.join(x.dir, "signals.csv"))))
        self.assertEqual([(r["symbol"], r["taken"]) for r in sig], [("C0USDT", "yes"), ("C1USDT", "yes")])
        self.assertIn("25% long", x.st["last_check"]["note"])

    def test_below_gate_no_entries(self):
        b, x, _ = make(n_coins=9, longs=2)                     # 22%
        x.check(CLOSE + 15, CLOSE)
        self.assertEqual(x.st["pos"], [])
        sig = list(csv.DictReader(open(os.path.join(x.dir, "signals.csv"))))
        self.assertTrue(all("gate not passed" in r["reason"] for r in sig))

    def test_eligibility(self):
        b, x, syms = make(n_coins=8, longs=2)
        b.data.qv["C7USDT"] = 49e6                             # below $50M
        b.data.kl["C6USDT"] = series(150)                      # fewer than 200 candles
        x.check(CLOSE + 15, CLOSE)
        self.assertEqual(x.st["last_check"]["eligible"], 6)

    def test_stale_candle_left_out(self):
        b, x, syms = make(n_coins=8, longs=2)
        b.data.kl["C0USDT"] = b.data.kl["C0USDT"][:-1]        # the last closed candle is not the expected one
        x.check(CLOSE + 15, CLOSE)
        self.assertEqual(x.st["last_check"]["eligible"], 7)

    def test_late_check_trails_but_no_entries(self):
        b, x, syms = make(n_coins=8, longs=2)
        x.check(CLOSE + 11 * 60, CLOSE)
        self.assertEqual(x.st["pos"], [])
        sig = list(csv.DictReader(open(os.path.join(x.dir, "signals.csv"))))
        self.assertTrue(all("late" in r["reason"] for r in sig))
        self.assertEqual(x.st["last_close"], CLOSE)

    def test_tick_runs_one_check_per_close(self):
        b, x, syms = make(n_coins=8, longs=2)
        x.st["last_close"] = CLOSE - H4
        x.tick(CLOSE + 5)                                     # before +15 s: nothing
        self.assertEqual(x.st["last_close"], CLOSE - H4)
        x.tick(CLOSE + 16)
        self.assertEqual(x.st["last_close"], CLOSE)
        self.assertEqual(len(x.st["pos"]), 2)
        x.tick(CLOSE + 100)
        self.assertEqual(len(x.st["pos"]), 2)

    def test_half_exit_then_stop_one_trade_row(self):
        b, x, syms = make(n_coins=8, longs=2)
        x.check(CLOSE + 15, CLOSE)
        p = x.st["pos"][0]
        bal0 = x.book()["balance"]
        b.px[p["symbol"]] = p["half_at"] + 0.01
        x.check_prices(CLOSE + 100)
        self.assertTrue(p["half"])
        self.assertAlmostEqual(p["qty_open"], p["qty"] / 2)
        stop = p["stop"]
        self.assertEqual(p["stop"], p["orig_stop"])            # the stop stays
        self.assertGreater(x.book()["balance"], bal0)
        x.check_prices(CLOSE + 130)
        self.assertTrue(p["half"])                             # once
        self.assertEqual([e[0] for e in b.events].count("BREADTH_PARTIAL"), 1)
        b.px[p["symbol"]] = stop - 0.5
        x.check_prices(CLOSE + 160)
        self.assertNotIn(p, x.st["pos"])
        ex = [e for e in b.events if e[0] == "BREADTH_EXIT"][0][1]
        self.assertEqual((ex["reason"], ex["half_closed"]), ("STOP", True))
        rows = list(csv.DictReader(open(b.trades_file)))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["strategy"], B.BOOK)
        self.assertIn("half", rows[0]["setup"])
        bk = x.book()
        self.assertEqual(bk["trades"], 1)
        self.assertEqual(bk["wins"], 1 if ex["net_pnl_usd"] > 0 else 0)
        # the balance moved by exactly the trade's net
        self.assertAlmostEqual(bk["balance"] - 1000, ex["net_pnl_usd"], places=3)

    def test_trail_after_close_and_exit_if_past(self):
        b, x, syms = make(n_coins=8, longs=2)
        x.check(CLOSE + 15, CLOSE)
        p = x.st["pos"][0]
        s0 = p["stop"]
        # next close: the coin rose, the last 10 lows are above the stop -> stop up, never down later
        cs = b.data.kl[p["symbol"]]
        nxt = [{"t": CLOSE + i * H4, "o": 110, "h": 112, "l": 109 + i, "c": 111, "qv": 1e7} for i in range(10)]
        b.data.kl[p["symbol"]] = cs + nxt
        b.px[p["symbol"]] = 111
        x.check(CLOSE + 10 * H4 + 15, CLOSE + 10 * H4)
        self.assertEqual(p["stop"], 105.5 * 0 + min(k["l"] for k in (cs + nxt)[-10:]))
        self.assertGreater(p["stop"], s0)
        hi = p["stop"]
        b.data.kl[p["symbol"]] = cs + nxt + [{"t": CLOSE + 10 * H4, "o": 111, "h": 111, "l": 90, "c": 111, "qv": 1e7}]
        b.px[p["symbol"]] = 111
        x.check(CLOSE + 11 * H4 + 15, CLOSE + 11 * H4)
        self.assertEqual(p["stop"], hi)                        # never loosened
        # price already through the raised stop at the check -> closed at once
        b.data.kl[p["symbol"]] = b.data.kl[p["symbol"]] + [{"t": CLOSE + 11 * H4, "o": 120, "h": 125, "l": 130, "c": 121, "qv": 1e7}]
        b.px[p["symbol"]] = 105.0
        x.check(CLOSE + 12 * H4 + 15, CLOSE + 12 * H4)
        self.assertNotIn(p, x.st["pos"])
        ex = [e for e in b.events if e[0] == "BREADTH_EXIT"][0][1]
        self.assertEqual(ex["reason"], "TRAILING STOP")

    def test_breaker_blocks_entries_and_persists(self):
        b, x, syms = make(n_coins=8, longs=2)
        x.st["eq_hist"] = [[CLOSE - 3600, 1100.0]]             # equity 1000 is 9% under the 24h high
        x.check(CLOSE + 15, CLOSE)
        self.assertEqual(x.st["pos"], [])
        self.assertGreater(x.st["breaker"]["until"], CLOSE + 23 * 3600)
        st = json.loads(json.dumps(b.state))                   # restart: a new object on the saved state
        b.state = st
        x2 = B.Breadth(b, B.load_cfg({}))
        x2.retry_wait = 0
        x2.st["eq_hist"] = []
        x2.check(CLOSE + H4 + 15, CLOSE + H4)
        self.assertEqual(x2.st["pos"], [])
        self.assertTrue(x2.st["last_check"]["breaker"])

    def test_restart_with_open_trades(self):
        b, x, syms = make(n_coins=8, longs=2)
        x.check(CLOSE + 15, CLOSE)
        b.state = json.loads(json.dumps(b.state))
        x2 = B.Breadth(b, B.load_cfg({}))
        x2.retry_wait = 0
        self.assertEqual(len(x2.st["pos"]), 2)
        self.assertEqual(x2.st["last_close"], CLOSE)
        p = x2.st["pos"][0]
        b.px[p["symbol"]] = p["stop"] - 1
        x2.tick(CLOSE + 200)
        self.assertEqual(len(x2.st["pos"]), 1)
        self.assertEqual(x2.st["last_close"], CLOSE)           # no second check for the same close

    def test_already_held_counts_in_the_gate(self):
        b, x, syms = make(n_coins=8, longs=2)
        x.check(CLOSE + 15, CLOSE)
        x.check(CLOSE + 16, CLOSE)                             # same candles again: both held
        self.assertEqual(x.st["last_check"]["long"], 2)
        self.assertEqual(len(x.st["pos"]), 2)
        sig = list(csv.DictReader(open(os.path.join(x.dir, "signals.csv"))))
        self.assertEqual(sig[-1]["reason"], "already held")

    def test_stop_too_wide_skipped(self):
        b, x, syms = make(n_coins=8, longs=2)
        for s in syms[:2]:
            b.data.kl[s][-1].update(h=600.0, c=105.5)          # huge ATR -> D >= 18% of the price
        x.check(CLOSE + 15, CLOSE)
        sig = list(csv.DictReader(open(os.path.join(x.dir, "signals.csv"))))
        self.assertEqual([r["reason"][-6:] for r in sig], [">= 18%", ">= 18%"])
        self.assertEqual(x.st["pos"], [])

    def test_funding_paid_and_received(self):
        b, x, syms = make(n_coins=8, longs=2)
        x.check(CLOSE + 15, CLOSE)
        p = x.st["pos"][0]
        b.data.pi[p["symbol"]] = (CLOSE + 3600) * 1000
        x.funding(CLOSE + 100)
        self.assertEqual(p["nft"], (CLOSE + 3600) * 1000)
        bal = x.book()["balance"]
        b.data.fr[p["symbol"]] = ((CLOSE + 3600) * 1000, -0.0002, 100.0)   # longs receive a negative rate
        x.funding(CLOSE + 3700)
        self.assertAlmostEqual(p["funding"], -0.0002 * p["qty_open"] * 100.0)
        self.assertAlmostEqual(x.book()["balance"] - bal, 0.0002 * p["qty_open"] * 100.0)
        self.assertEqual(p["nft"], 0)

    def test_liquidation_and_manual_close(self):
        b, x, syms = make(n_coins=8, longs=2)
        x.check(CLOSE + 15, CLOSE)
        p = x.st["pos"][0]
        b.px[p["symbol"]] = p["liq"] - 1
        x.check_prices(CLOSE + 100)
        ex = [e for e in b.events if e[0] == "BREADTH_EXIT"][0][1]
        self.assertEqual(ex["reason"], "LIQUIDATED")
        out = x.command("/bbclose all")
        self.assertIn("closed (paper)", out)
        self.assertEqual(x.st["pos"], [])
        self.assertIn(B.BOOK, x.command("/bb"))

    def test_universe_build_excludes_stables_and_tradfi(self):
        b = FakeBot()
        x = B.Breadth(b, B.load_cfg({}))
        b.data.info = [("BTCUSDT", "COIN"), ("USDCUSDT", "COIN"), ("PAXGUSDT", "COIN"), ("TSLAUSDT", "EQUITY"),
                       ("ETHUSDT", "COIN")]
        ms = B.month_start(CLOSE)
        b.data.d1 = {s: [[(ms - 86400) * 1000, "1", "1", "1", "1", "0", 0, str(v)]]
                     for s, v in (("BTCUSDT", 9e9), ("ETHUSDT", 5e9), ("USDCUSDT", 9e10), ("PAXGUSDT", 9e10),
                                  ("TSLAUSDT", 9e10))}
        top = x.build_universe(CLOSE)
        self.assertEqual(top, ["BTCUSDT", "ETHUSDT"])
        self.assertEqual(x.st["universe"]["month"], "2026-12")


if __name__ == "__main__":
    unittest.main()

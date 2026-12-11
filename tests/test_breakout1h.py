"""1H BREAKOUT / 1H BREAKDOWN (breakout1h.py, 29 Nov 2026) in the shared LONG BOOK / SHORT BOOK: the range rule on
1H bodies, extension, the 5m break with the hammer filter, entry through the executor, MID_CLOSE and the 2% hard stop."""
import csv
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import breakout1h as B  # noqa: E402
from tests import test_rsi1h as TR  # noqa: E402

H = TR.T0 + 10 * 3600                     # the 1H close at which the range forms (UTC hour)
P1, P5 = 3600, 300


def c1(t, o, c, hi=None, lo=None):
    return {"time": t, "open": o, "high": hi if hi is not None else max(o, c) + 0.05,
            "low": lo if lo is not None else min(o, c) - 0.05, "close": c, "volume": 1}


def good3(t_end=H):
    """Bodies 100.00-100.25, 100.03-100.27, 100.02-100.28: zone 100.00-100.28 (0.28%), sizes 0.24-0.26%."""
    return [c1(t_end - 3 * P1, 100.00, 100.25), c1(t_end - 2 * P1, 100.27, 100.03), c1(t_end - P1, 100.02, 100.28)]


class Rules(unittest.TestCase):
    def test_good_range(self):
        r = B.range_of(good3())
        self.assertEqual((r["zone_bottom"], r["zone_top"]), (100.00, 100.28))
        self.assertAlmostEqual(r["mid"], 100.14)
        self.assertAlmostEqual(r["zone_pct"], 0.28, places=6)

    def test_zone_07_pct_is_no_range(self):
        c = [c1(0, 100.00, 100.30), c1(P1, 100.40, 100.10), c1(2 * P1, 100.70, 100.42)]      # zone 100.00-100.70
        self.assertIsNone(B.range_of(c))

    def test_bodies_02_and_035_pct_is_no_range(self):
        c = [c1(0, 100.00, 100.20), c1(P1, 100.35, 100.00), c1(2 * P1, 100.05, 100.25)]      # 0.35 > 1.4 x 0.20
        self.assertIsNone(B.range_of(c))

    def test_doji_is_no_range(self):
        c = [c1(0, 100.00, 100.25), c1(P1, 100.12, 100.13), c1(2 * P1, 100.02, 100.26)]      # 0.01% body
        self.assertIsNone(B.range_of(c))

    def test_bodies_must_overlap(self):
        c = [c1(0, 100.00, 100.15), c1(P1, 100.16, 100.31), c1(2 * P1, 100.15, 100.30)]
        self.assertIsNone(B.range_of(c))

    def test_hammer_filter(self):
        long_ok = c1(0, 100.30, 100.40, hi=100.45, lo=100.29)
        inv_hammer = c1(0, 100.30, 100.40, hi=100.62, lo=100.29)                              # upper wick 2.2x
        self.assertFalse(B.bad_wick(long_ok, "long"))
        self.assertTrue(B.bad_wick(inv_hammer, "long"))
        hammer = c1(0, 99.98, 99.90, hi=99.99, lo=99.66)                                      # lower wick 3x
        self.assertTrue(B.bad_wick(hammer, "short"))


class Live(unittest.TestCase):
    SYM = "BOUSDT"
    ev = TR.Runner.ev

    def setUp(self):
        TR.Runner.setUp(self)
        self.x = self.b.bo1h
        self.assertIsNotNone(self.x)
        self.x.ensure_books()
        self.fd.add(self.SYM, 11, 9_000_000, [])
        self.r.prods = self.r.universe()
        self.fd.depth_qty = 1e9
        self.fd.request = lambda m, path, params=None: (
            {"price": str(self.fd.px[params["symbol"]])} if params and params.get("symbol")
            else [{"symbol": s, "price": str(p)} for s, p in self.fd.px.items()])
        self.fd.c1h[self.SYM] = good3()
        self.x.on_hour(H + 9, H, self.x.fetch_1h([self.SYM], H))

    def five(self, *ohlc, start=H):
        """5m candles from `start`, the last one closing at the returned bar."""
        cs = [c1(start + i * P5, o, c, hi, lo) for i, (o, hi, lo, c) in enumerate(ohlc)]
        self.fd.c5[self.SYM] = cs
        return cs[-1]["time"] + P5

    def run5(self, bar):
        self.b._all_px = None
        sigs = self.x.on_5m(bar + 9, bar, self.x.fetch_5m([self.SYM], bar))
        for _, run in sorted(sigs, key=lambda s: -s[0]):
            run()
        return sigs

    def rows(self):
        with open(os.path.join(self.d, "candidates.csv"), newline="") as fh:
            return list(csv.DictReader(fh))

    def test_range_formed_and_extends(self):
        r = self.x.st["ranges"][self.SYM]
        self.assertEqual((r["zone_bottom"], r["zone_top"], len(r["candles"])), (100.00, 100.28, 3))
        e = self.ev("1H_RANGE")[-1]
        self.assertEqual((e["status"], e["book"], e["strategy"]), ("formed", "LONG BOOK / SHORT BOOK",
                                                                   "1H BREAKOUT / 1H BREAKDOWN"))
        self.fd.c1h[self.SYM] = good3() + [c1(H, 100.10, 100.20)]                            # 4th candle inside
        self.x.on_hour(H + P1 + 9, H + P1, self.x.fetch_1h([self.SYM], H + P1))
        self.assertEqual(len(self.x.st["ranges"][self.SYM]["candles"]), 4)
        self.assertEqual(self.ev("1H_RANGE")[-1]["status"], "extended")
        self.assertEqual(self.x.st["ranges"][self.SYM]["zone_top"], 100.28)                   # zone unchanged

    def test_breakout_enters_long_book(self):
        bar = self.five((100.10, 100.20, 100.05, 100.15), (100.15, 100.42, 100.14, 100.40))   # closes above 100.28
        self.fd.px[self.SYM] = 100.40
        self.run5(bar)
        t = self.b.book("LONG BOOK")["open_trade"]
        self.assertEqual((t["symbol"], t["side"], t["strategy"], t["strategy_name"], t["leverage"]),
                         (self.SYM, "long", "bo1h", "1H BREAKOUT", 15))
        self.assertAlmostEqual(t["stop"], t["entry"] * 0.98, delta=0.011)                    # 2% hard stop
        self.assertAlmostEqual(t["risk0"], t["entry"] * 0.02)                                # 1R = 2%
        self.assertEqual((t["be_r"], t["trail_start_r"]), (1, 3))
        self.assertLessEqual(t["exec"]["entry_cap"], 100.40 * 1.001)
        self.assertTrue(t["extra"]["detail"].startswith("range 3 x 1H"))
        self.assertIn("5m close 100.4 above the zone", t["extra"]["detail"])
        self.assertIn("exit on a 5m close below 100.14 or hard stop 2%", t["extra"]["detail"])
        self.assertIn("ENTERED [LONG BOOK · 1H BREAKOUT]", self.sent[-1])
        self.assertNotIn(self.SYM, self.x.st["ranges"])                                      # a range ends at its break
        row = self.rows()[-1]
        self.assertEqual((row["book"], row["strategy"], row["taken"]), ("LONG BOOK", "1H BREAKOUT", "yes"))
        e = [kw for typ, kw in self.events if typ == "ENTRY"][-1]
        self.assertEqual((e["book"], e["strategy"]), ("LONG BOOK", "1H BREAKOUT"))

    def test_breakdown_hammer_is_skipped(self):
        bar = self.five((100.10, 100.20, 100.05, 100.15), (99.98, 99.99, 99.66, 99.90))       # lower wick 3x the body
        self.fd.px[self.SYM] = 99.90
        self.run5(bar)
        self.assertEqual(self.b.book_trades("SHORT BOOK"), [])
        s = self.ev("1H_SKIP")[-1]
        self.assertTrue(s["reason"].startswith("hammer"))
        self.assertEqual((s["book"], s["strategy"]), ("SHORT BOOK", "1H BREAKDOWN"))
        self.assertNotIn(self.SYM, self.x.st["ranges"])
        self.assertEqual((self.rows()[-1]["taken"], self.rows()[-1]["reason"]), ("no", "hammer"))

    def test_book_full_is_skipped_not_entered_later(self):
        self.b.book("SHORT BOOK")["open_trade"] = {"symbol": "XUSDT", "product_id": 999, "side": "short", "margin": 100.0}
        bar = self.five((100.10, 100.20, 100.05, 100.15), (100.00, 100.01, 99.88, 99.90))
        self.fd.px[self.SYM] = 99.90
        self.run5(bar)
        self.assertEqual(len(self.b.book_trades("SHORT BOOK")), 1)
        self.assertIn("while the book was full", self.ev("1H_SKIP")[-1]["reason"])
        self.assertEqual(self.rows()[-1]["reason"], "book full")
        self.assertNotIn(self.SYM, self.x.st["ranges"])

    def test_break_before_it_was_watched_is_no_late_entry(self):
        bar = self.five((100.15, 100.42, 100.14, 100.40), (100.40, 100.45, 100.35, 100.41))  # broke one candle earlier
        self.fd.px[self.SYM] = 100.41
        self.run5(bar)
        self.assertEqual(self.b.book_trades("LONG BOOK"), [])
        self.assertIn("before it was watched: no late entry", self.ev("1H_SKIP")[-1]["reason"])

    def test_price_past_the_cap_is_skipped(self):
        bar = self.five((100.10, 100.20, 100.05, 100.15), (100.15, 100.42, 100.14, 100.40))
        self.fd.px[self.SYM] = 100.40 * 1.003                                                 # 0.3% further already
        self.run5(bar)
        self.assertEqual(self.b.book_trades("LONG BOOK"), [])
        self.assertIn("price past the cap: no late entry", self.ev("1H_SKIP")[-1]["reason"])

    def short_trade(self):
        bar = self.five((100.10, 100.20, 100.05, 100.15), (100.00, 100.01, 99.88, 99.90))      # breakdown, small wick
        self.fd.px[self.SYM] = 99.90
        self.run5(bar)
        t = self.b.book("SHORT BOOK")["open_trade"]
        self.assertEqual((t["side"], t["strategy_name"]), ("short", "1H BREAKDOWN"))
        return t, bar

    def test_mid_close_exit_on_a_short(self):
        t, bar = self.short_trade()
        t["opened_ts"] = bar + 9
        nxt = bar + P5
        self.fd.c5[self.SYM].append(c1(bar, 99.95, 100.20, hi=100.22, lo=99.94))           # closes above the mid 100.14
        self.fd.px[self.SYM] = 100.20
        self.x.check_mid_exits(nxt + 9, nxt)
        self.assertEqual(self.b.book_trades("SHORT BOOK"), [])
        x = [kw for typ, kw in self.events if typ == "EXIT"][-1]
        self.assertEqual((x["reason"], x["book"], x["strategy"]), ("MID_CLOSE", "SHORT BOOK", "1H BREAKDOWN"))
        self.assertIn("TRADE CLOSED [SHORT BOOK · 1H BREAKDOWN]", self.sent[-1])
        self.assertIn("above the middle line 100.14", self.sent[-1])
        with open(os.path.join(self.d, "trades.csv"), newline="") as fh:
            row = list(csv.DictReader(fh))[-1]
        self.assertEqual((row["strategy"], row["strategy_name"], row["exit_reason"]), ("SHORT BOOK", "1H BREAKDOWN", "MID_CLOSE"))

    def test_close_on_the_mid_side_that_is_fine_keeps_the_trade(self):
        t, bar = self.short_trade()
        t["opened_ts"] = bar + 9
        nxt = bar + P5
        self.fd.c5[self.SYM].append(c1(bar, 99.95, 100.10, hi=100.12, lo=99.94))           # below the mid: stays
        self.x.check_mid_exits(nxt + 9, nxt)
        self.assertEqual(len(self.b.book_trades("SHORT BOOK")), 1)

    def test_2pct_adverse_hits_the_hard_stop(self):
        t, bar = self.short_trade()
        e = t["entry"]
        t["last_checked"] = bar + 60
        self.fd.m1 = {self.SYM: [{"time": bar + 60, "open": e, "high": e * 1.021, "low": e, "close": e * 1.01, "volume": 1}]}
        self.b.manage_ema20_paper(t, bar + 125)
        self.assertEqual(self.b.book_trades("SHORT BOOK"), [])
        x = [kw for typ, kw in self.events if typ == "EXIT"][-1]
        self.assertEqual(x["reason"], "HARD_STOP")
        self.assertAlmostEqual(x["exit_price"], t["stop"])

    def test_expiry(self):
        self.x.expire(H + 24 * P1)
        self.assertEqual(self.x.st["ranges"], {})
        self.assertEqual(self.ev("1H_EXPIRE")[-1]["symbol"], self.SYM)


class SharedBooks(unittest.TestCase):
    """The arbiter in Bot.tick: signals of both strategies run highest 24h volume first. Since 1 Dec 2026 4H RETRACE
    has its own books (up to 3 trades each); 1H BREAKOUT / BREAKDOWN is off by default (BO1H_ENABLED=0)."""
    ev = TR.Runner.ev

    def setUp(self):
        TR.Runner.setUp(self)
        self.b.bo1h.ensure_books()
        self.b.retrace.ensure_books()

    def test_15x_and_volume_order(self):
        self.assertEqual((self.b.bo1h.c["leverage"], self.b.retrace.c["leverage"]), (15, 15))
        self.assertEqual((self.b.bo1h.c["max_open"], self.b.retrace.c["max_open"]), (2, 3))
        self.assertEqual((self.b.bo1h.c["hard_stop"], self.b.retrace.c["stop_pct"]), (0.02, 0.02))
        order = []
        sigs = [(1_000, lambda: order.append("retrace, low vol")), (9_000, lambda: order.append("breakout, high vol"))]
        self.b.retrace.tick = lambda now, defer=False: [sigs[0]]
        self.b.bo1h.tick = lambda now, defer=False: [sigs[1]]
        self.b.rsi1h = self.b.ema20 = None
        self.b.cfg["enable_poc"] = False
        self.b.handle_telegram = lambda: None
        self.b.manage_open_trades = lambda now: None
        self.b.session_tasks = lambda now: None
        self.b.sweep_retired = lambda: None
        self.b.tick(TR.T0)
        self.assertEqual(order, ["breakout, high vol", "retrace, low vol"])

    def test_retired_books_are_not_listed(self):
        self.b.state["books"]["EMA20 LONG"] = dict(self.b.new_book(80.0), retired_at="2026-11-29T00:00:00+05:30")
        self.b.state["books"]["LONG BOOK (v1)"] = dict(self.b.new_book(92.2), retired_at="2026-12-01T19:30:00+05:30")
        self.assertNotIn("EMA20 LONG", self.b.book_names())
        self.assertNotIn("LONG BOOK (v1)", self.b.book_names())
        self.assertIn("4H RETRACE LONG", self.b.book_names())


class StartupLive(unittest.TestCase):
    """The bot as the live .env starts it (8 Dec 2026: FIB_ENABLED=0, no NSE4_ENABLED key): the four NSE4 books.
    29 Nov 2026: the first shared-books deploy crashed in startup (trades.csv header)."""
    def test_starts_with_only_the_nse4_books(self):
        import tempfile
        from unittest import mock
        import bot
        env = {"EXCHANGE": "binance", "DRY_RUN": "1", "ENABLE_POC": "0", "ENABLE_SHORT": "0", "ENABLE_LONG": "0",
               "ENABLE_BREAKOUT": "0", "START_CAPITAL_INR": "11890", "USD_INR_RATE": "85", "FIB_ENABLED": "0"}
        clear = ("RSI1H_ENABLED", "EMA20_ENABLED", "RETRACE_ENABLED", "BO1H_ENABLED", "NSE4_ENABLED", "WILD_ENABLED")
        with mock.patch.dict(os.environ, env):
            for k in clear:
                os.environ.pop(k, None)
            cfg = bot.make_cfg()
            cfg["data_dir"] = tempfile.mkdtemp()
            b = bot.Bot(cfg)
        self.assertIsNone(b.rsi1h)
        self.assertIsNone(b.ema20)
        self.assertIsNone(b.retrace)                                  # 4H RETRACE stopped for good (4 Dec 2026)
        self.assertIsNone(b.fib)                                      # FIB 61.8 retired (8 Dec 2026)
        self.assertIsNone(b.bo1h)
        self.assertIsNotNone(b.nse4)
        self.assertIsNotNone(b.wild)                                  # WILD SHORT NEUTRAL (11 Dec 2026), on by default
        b.state["exchange"] = "binance"
        b.state["books"] = {"FIB 61.8 LONG": dict(b.new_book(87.2), retired_at="2026-12-08T15:30:00+05:30"),
                            "LONG BOOK (v1)": dict(b.new_book(92.2), retired_at="2026-12-01T19:30:00+05:30")}
        b.state["announce"] = "08 Dec 2026 16:00 IST: new books ..."
        sent = []
        b.tg.send = sent.append
        b.get_products = lambda force=False: [{"id": 1, "symbol": "BTCUSDT", "tick": 0.1, "cv": 0.001,
                                               "type": "perpetual_futures", "stock_token": False}]
        b.startup()
        self.assertEqual(b.book_names(), ["2H RSI SHORT", "2H RSI LONG", "1H BREAKOUT", "1H BREAKDOWN"])
        self.assertEqual([b.book(n)["balance"] for n in b.book_names()], [100.0] * 4)
        start = next(m for m in sent if m.startswith("Bot started"))
        self.assertIn("NSE4 books [PAPER]: 1H BREAKOUT, 1H BREAKDOWN, 2H RSI SHORT, 2H RSI LONG - $100 each, 5x", start)
        self.assertNotIn("FIB 61.8", start)
        self.assertIn("WILD SHORT NEUTRAL: $1000.00 cash, 0 positions; rebalance daily 00:01 UTC", start)
        self.assertEqual(b.state["books"]["WILD SHORT NEUTRAL"]["balance"], 1000.0)   # its own book, not in BOOKS
        self.assertNotIn("One position at a time", start)               # the old POC-era lines are left out
        self.assertEqual(sent[-1], "08 Dec 2026 16:00 IST: new books ...")   # the one-line announcement, once
        self.assertNotIn("announce", b.state)
        self.assertNotIn("Breakout ranges armed", b.status_text())
        self.assertIn("NSE4: universe 0", b.status_text())
        with open(b.trades_file) as fh:
            self.assertTrue(fh.readline().rstrip().endswith("strategy_name,leg_atr,us_hours"))


if __name__ == "__main__":
    unittest.main()

"""4H RETRACE LONG / SHORT (retrace4h.py): the big-candle rule, then the live flow through the bot with a fake Binance
client: scan -> armed -> price back at the mid -> capped IOC entry (cap 0.1% past the mid) -> stop 2%, BE 2R (29 Nov 2026: inside the shared LONG / SHORT BOOK, 15x)."""
import csv
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import retrace4h as X  # noqa: E402
from tests.test_rsi1h import Runner, T0  # noqa: E402

P4 = 14400
BAR0 = T0 - T0 % P4


def candles(n=30, big=None, t0=BAR0):
    """n 4h candles with bodies of 1.0 (open 100 -> 101, range 100-101.2); `big` = (o, h, l, c) for the last one."""
    out = []
    for i in range(n):
        o, c = (100.0, 101.0) if i % 2 == 0 else (101.0, 100.0)
        out.append({"time": t0 + i * P4, "open": o, "high": 101.2, "low": 99.8, "close": c, "volume": 1})
    if big:
        o, h, lo, c = big
        out.append({"time": t0 + n * P4, "open": o, "high": h, "low": lo, "close": c, "volume": 1})
    return out


class Rules(unittest.TestCase):
    def test_big_green_candle(self):
        c = candles(big=(100.0, 103.1, 99.9, 103.0))          # body 3.0 > 2 x 1.0, 3.0 / 3.2 = 94% of the range
        s = X.setup_at(c, len(c) - 1)
        self.assertEqual((s["side"], s["mid"]), ("long", (103.1 + 99.9) / 2))
        self.assertAlmostEqual(s["body_x"], 3.0)

    def test_red_is_short(self):
        s = X.setup_at(candles(big=(103.0, 103.1, 99.9, 100.0)), 30)
        self.assertEqual(s["side"], "short")

    def test_small_body_or_long_wicks_rejected(self):
        self.assertIsNone(X.setup_at(candles(big=(100.0, 101.9, 99.9, 101.8)), 30))   # body 1.8 < 2 x 1.0
        self.assertIsNone(X.setup_at(candles(big=(100.0, 104.5, 99.5, 103.0)), 30))   # 3.0 / 5.0 = 60% < 80%

    def test_needs_24_candles_before(self):
        self.assertIsNone(X.setup_at(candles(n=20, big=(100.0, 103.1, 99.9, 103.0)), 20))

    def test_touched(self):
        self.assertTrue(X.touched("long", 101.5, 101.4, 102))
        self.assertFalse(X.touched("long", 101.5, 101.6, 102))
        self.assertTrue(X.touched("short", 101.5, 101.0, 101.5))


class Live(unittest.TestCase):
    SYM = "RTUSDT"
    ev = Runner.ev

    def setUp(self):
        Runner.setUp(self)
        self.x = self.b.retrace
        self.assertIsNotNone(self.x)
        self.x.ensure_books()
        self.fd.add(self.SYM, 9, 3_000_000, [])
        self.r.prods = self.r.universe()
        self.fd.depth_qty = 1e9
        self.fd.request = lambda m, path, params=None: (
            {"price": str(self.fd.px[params["symbol"]])} if params and params.get("symbol")
            else [{"symbol": s, "price": str(p)} for s, p in self.fd.px.items()])

    def scan(self, c4):
        """4h close right after the last candle in c4 (plus an optional forming candle)."""
        self.fd.c4 = {self.SYM: c4}
        orig = self.fd.candles
        self.fd.candles = lambda sym, res, count, now=None: (
            [x for x in self.fd.c4.get(sym, []) if now is None or x["time"] <= now] if res == "4h" else orig(sym, res, count, now))
        bar = c4[-1]["time"] + P4
        self.x.on_close(bar + 9, bar, self.x.fetch_all([self.SYM], bar))
        return bar

    def poll(self, now):
        self.b._all_px = None
        self.x.poll(now)

    def test_arm_enter_at_mid_stop_and_be(self):
        c = candles(big=(100.0, 103.1, 99.9, 103.0))
        bar = self.scan(c)
        key = f"{self.SYM}|long|{c[-1]['time']}"
        a = self.x.st["armed"][key]
        self.assertEqual(a["mid"], 101.5)
        self.assertEqual(a["expires"], c[-1]["time"] + P4 + 24 * 3600)
        self.assertEqual(self.ev("4H_SETUP")[-1]["mid"], 101.5)
        self.assertEqual(self.ev("4H_ARMED")[-1]["symbol"], self.SYM)
        self.fd.px[self.SYM] = 101.6
        self.poll(bar + 60)
        self.assertEqual(self.b.book_trades("4H RETRACE LONG"), [])          # not back at the mid yet
        self.fd.px[self.SYM] = 101.5
        self.poll(bar + 63)
        t = self.b.book("4H RETRACE LONG")["open_trade"]
        self.assertEqual((t["symbol"], t["side"], t["strategy"], t["book"]), (self.SYM, "long", "retrace4h", "4H RETRACE LONG"))
        self.assertAlmostEqual(t["stop"], t["entry"] * 0.98, delta=0.011)   # 2% stop (29 Nov)
        self.assertAlmostEqual(t["risk0"], t["entry"] * 0.02)               # 1R = 2% of the entry
        self.assertEqual((t["be_r"], t["trail_start_r"]), (2, 3))
        self.assertAlmostEqual(t["exec"]["entry_cap"], 101.6)                 # 0.1% past the mid (101.5 x 1.001)
        self.assertNotIn(key, self.x.st["armed"])
        self.assertIn("ENTERED [4H RETRACE LONG]", self.sent[-1])     # book + strategy (29 Nov)
        with open(os.path.join(self.d, "candidates.csv"), newline="") as fh:
            row = list(csv.DictReader(fh))[-1]
        self.assertEqual((row["book"], row["taken"], row["level"]), ("4H RETRACE LONG", "yes", "101.5"))
        self.assertEqual((row["strategy"], t["strategy_name"]), ("4H RETRACE LONG", "4H RETRACE LONG"))
        # BE at 2R (not 1R): 1.5R up keeps the stop, 2R moves it to the entry
        e, r = t["entry"], t["risk0"]
        self.fd.m1 = {self.SYM: [{"time": bar + 120, "open": e, "high": e + 1.5 * r, "low": e, "close": e + 1.5 * r, "volume": 1}]}
        t["last_checked"] = bar + 120
        self.assertIsNone(self.b.check_exit_by_candles(t, bar + 185))
        self.assertFalse(t["be_moved"])
        self.fd.m1[self.SYM].append({"time": bar + 180, "open": e, "high": e + 2.05 * r, "low": e + r, "close": e + 2 * r, "volume": 1})
        self.b.check_exit_by_candles(t, bar + 245)
        self.assertTrue(t["be_moved"])
        self.assertIn("Profit reached 2R", next(m for m in self.sent if m.startswith("STOP MOVED")))

    def test_short_book_and_separate_margin(self):
        c = candles(big=(103.0, 103.1, 99.9, 100.0))
        bar = self.scan(c)
        self.b.book("4H RETRACE LONG")["open_trade"] = {"symbol": "XUSDT", "product_id": 99, "side": "long", "margin": 100.0}
        self.fd.px[self.SYM] = 101.55
        self.poll(bar + 60)
        t = self.b.book("4H RETRACE SHORT")["open_trade"]
        self.assertEqual((t["side"], t["book"]), ("short", "4H RETRACE SHORT"))
        self.assertAlmostEqual(t["stop"], t["entry"] * 1.02, delta=0.011)

    def test_beyond_cap_is_retried_not_lost(self):
        c = candles(big=(100.0, 103.1, 99.9, 103.0))
        bar = self.scan(c)
        self.fd.px[self.SYM] = 101.5
        self.fd.books = {self.SYM: ([(101.0, 1e9)], [(101.9, 1e9)])}         # ask 101.9 > cap 101.6
        self.poll(bar + 60)
        self.assertEqual(self.b.book_trades("4H RETRACE LONG"), [])
        self.assertEqual(self.ev("4H_SKIP")[-1]["reason"][:8], "best ask")
        self.assertEqual(len(self.x.st["armed"]), 1)                         # still armed, retried after 60 s
        del self.fd.books[self.SYM]
        self.poll(bar + 70)
        self.assertEqual(self.b.book_trades("4H RETRACE LONG"), [])          # retry cool-down
        self.poll(bar + 121)
        self.assertEqual(len(self.b.book_trades("4H RETRACE LONG")), 1)

    def test_expiry(self):
        c = candles(big=(100.0, 103.1, 99.9, 103.0))
        bar = self.scan(c)
        self.x.expire(bar + 24 * 3600 + 1)
        self.assertEqual(self.x.st["armed"], {})
        self.assertIn("expired", self.ev("4H_CANCEL")[-1]["reason"])

    def test_older_setups_are_not_armed_after_a_restart(self):
        c = candles(big=(100.0, 103.1, 99.9, 103.0))
        c.append({"time": c[-1]["time"] + P4, "open": 103.0, "high": 103.2, "low": 102.6, "close": 102.9, "volume": 1})
        self.scan(c)                                    # first scan one candle after the big one: never armed late
        self.assertEqual(self.x.st["armed"], {})

    def test_no_price_watch_before_the_first_scan(self):
        self.x.st["armed"]["RTUSDT|long|1"] = {"symbol": self.SYM, "side": "long", "candle": 1, "mid": 101.5,
                                               "expires": BAR0 + 9 * P4, "next_try": 0, "vol24h": 1, "open": 100.0, "high": 103.1,
                                               "low": 99.9, "close": 103.0, "body_x": 3.0, "body_share": 0.94}
        self.fd.px[self.SYM] = 101.45                        # within 0.1% of the mid 101.5
        self.x.st["last_bar"] = BAR0 + 3 * P4               # no new 4h close: no scan, so not ready
        self.x.tick(BAR0 + 3 * P4 + 20)
        self.assertFalse(self.x.ready)
        self.assertEqual(self.b.book_trades("4H RETRACE LONG"), [])    # stale armed setups are not traded
        self.x.ready = True
        self.b._all_px = None
        self.x.tick(BAR0 + 3 * P4 + 30)
        self.assertEqual(len(self.b.book_trades("4H RETRACE LONG")), 1)

    def test_no_setup_no_arm(self):
        self.scan(candles())
        self.assertEqual(self.x.st["armed"], {})



class Stop15m(Live):
    """30 Nov 2026: 2% hard stop until the entry's 15m candle closes, then 1 tick beyond its low / high (max 2%)."""
    def enter(self, side="long"):
        big = (100.0, 103.1, 99.9, 103.0) if side == "long" else (103.0, 103.1, 99.9, 100.0)
        self.b.retrace.c["stop_15m"] = True            # 4 Dec 2026: off by default (RETRACE_15M_STOP=0)
        bar = self.scan(candles(big=big))
        self.fd.px[self.SYM] = 101.5
        self.poll(bar + 63)
        t = self.b.book("4H RETRACE LONG" if side == "long" else "4H RETRACE SHORT")["open_trade"]
        self.assertEqual(t["stop15"], {"close": bar + 900, "done": False})
        self.assertFalse(t["trail"])
        self.fd.m1 = {self.SYM: []}
        return t, bar

    def c15(self, bar, lo, hi):
        self.fd.c15[self.SYM] = [{"time": bar, "open": 101.5, "high": hi, "low": lo, "close": 101.6, "volume": 1}]

    def test_long_stop_moves_to_the_15m_low(self):
        t, bar = self.enter()
        self.assertAlmostEqual(t["stop"], t["entry"] * 0.98, delta=0.011)        # 2% until the 15m close
        self.c15(bar, 100.50, 101.90)                                             # low 0.99% below the entry
        self.b.manage_ema20_paper(t, bar + 600)                                   # before the close: unchanged
        self.assertFalse(t["stop15"]["done"])
        self.b.manage_ema20_paper(t, bar + 906)
        self.assertAlmostEqual(t["stop"], 100.49)
        self.assertEqual((t["stop15"]["why"], t["stop_source"]), ("15m low", "15m"))
        self.assertAlmostEqual(t["risk0"], t["entry"] - 100.49)                   # 1R = entry -> that stop
        self.assertTrue(t["trail"])
        e = self.ev("STOP_SET")[-1]
        self.assertAlmostEqual(e["stop"], 100.49)
        self.assertEqual((e["why"], e["candle_low"], e["book"], e["strategy"]), ("15m low", 100.50, "4H RETRACE LONG", "4H RETRACE LONG"))
        self.assertIn("STOP SET [4H RETRACE LONG] RTUSDT", self.sent[-1])
        self.assertIn("15m low", self.sent[-1])

    def test_low_further_than_2pct_keeps_the_2pct_stop(self):
        t, bar = self.enter()
        two = t["stop"]
        self.c15(bar, 98.80, 101.90)                                              # low 2.7% below
        self.b.manage_ema20_paper(t, bar + 906)
        self.assertEqual((t["stop"], t["stop15"]["why"], t["stop_source"]), (two, "2% cap", "hard"))
        self.assertAlmostEqual(t["risk0"], t["entry"] - two)

    def test_short_stop_moves_to_the_15m_high(self):
        t, bar = self.enter("short")
        self.c15(bar, 101.10, 102.40)                                             # high 0.89% above
        self.b.manage_ema20_paper(t, bar + 906)
        self.assertAlmostEqual(t["stop"], 102.41)
        self.assertEqual(t["stop15"]["why"], "15m high")
        self.assertEqual(self.ev("STOP_SET")[-1]["strategy"], "4H RETRACE SHORT")

    def test_hard_stop_before_the_15m_close_and_no_be_yet(self):
        t, bar = self.enter()
        e = t["entry"]
        self.fd.m1 = {self.SYM: [
            {"time": bar + 120, "open": e, "high": e * 1.045, "low": e, "close": e * 1.04, "volume": 1},  # 2.25R of 2%
        ]}
        t["last_checked"] = bar + 120
        self.b.manage_ema20_paper(t, bar + 185)
        self.assertFalse(t["be_moved"])                                           # no BE before the 15m stop is set
        self.fd.m1[self.SYM].append({"time": bar + 180, "open": e, "high": e, "low": e * 0.979, "close": e * 0.98, "volume": 1})
        self.b.manage_ema20_paper(t, bar + 245)
        self.assertEqual(self.b.book_trades("4H RETRACE LONG"), [])
        x = [kw for typ, kw in self.events if typ == "EXIT"][-1]
        self.assertEqual(x["reason"], "HARD_STOP")

    def test_be_at_2r_of_the_15m_stop(self):
        t, bar = self.enter()
        self.c15(bar, 100.50, 101.90)
        self.b.manage_ema20_paper(t, bar + 906)
        e, r = t["entry"], t["risk0"]
        self.fd.m1 = {self.SYM: [{"time": bar + 900, "open": e, "high": e + 2.05 * r, "low": e, "close": e + 2 * r, "volume": 1}]}
        t["last_checked"] = bar + 900
        self.b.manage_ema20_paper(t, bar + 965)
        self.assertTrue(t["be_moved"])
        self.assertAlmostEqual(t["stop"], 101.5, delta=0.011)

    def test_old_trade_without_stop15_is_unchanged(self):
        t, bar = self.enter()
        t.pop("stop15")
        t["trail"] = True
        old = t["stop"]
        self.c15(bar, 100.50, 101.90)
        self.b.manage_ema20_paper(t, bar + 906)
        self.assertEqual(t["stop"], old)
        self.assertEqual(self.ev("STOP_SET"), [])


if __name__ == "__main__":
    unittest.main()

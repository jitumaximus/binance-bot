"""4 Dec 2026: FIB 61.8 LONG / SHORT (fib618.py) and the 4H RETRACE fixed 2% stop / r_multiple fix."""
import os
import sys
import unittest
from datetime import datetime
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import fib618 as F  # noqa: E402
from tests import test_rsi1h as TR  # noqa: E402

H, M5 = 3600, 300
T0 = 1796400000 - 1796400000 % H          # a UTC hour (4 Dec 2026)


def pump(break_high, t0=T0):
    """26 closed 1h candles: flat (range 1), a swing high 103 at index 20 (3 lower highs on each side), a pullback to
    the leg low 100.0 (index 23), then the break candle closing above 103 with its high at break_high."""
    out = [{"time": t0 + i * H, "open": 100.0, "high": 100.5, "low": 99.5, "close": 100.0} for i in range(20)]
    for o, h, lo, c in ((100.0, 103.0, 100.0, 102.5), (102.5, 102.6, 101.4, 101.5), (101.5, 101.6, 100.4, 100.5),
                        (100.5, 100.6, 100.0, 100.2), (100.2, 100.9, 100.1, 100.8),
                        (100.8, break_high, 100.7, break_high - 0.1)):
        out.append({"time": t0 + len(out) * H, "open": o, "high": h, "low": lo, "close": c})
    return out


def mirror(cands, k=300.0):
    return [{"time": x["time"], "open": k - x["open"], "high": k - x["low"], "low": k - x["high"],
             "close": k - x["close"]} for x in cands]


def pump_with_leg_atr(target):
    lo, hi = 103.2, 140.0
    for _ in range(60):
        mid = (lo + hi) / 2
        d = F.find_break(pump(mid), "long")
        lo, hi = (mid, hi) if d["leg_atr"] < target else (lo, mid)
    return pump(mid)


class Rules(unittest.TestCase):
    def test_break_of_a_confirmed_swing(self):
        c = pump(112.0)
        d = F.find_break(c, "long")
        self.assertEqual((d["swing"], d["origin"], d["extreme"]), (103.0, 100.0, 112.0))
        self.assertEqual(d["break_time"], c[-1]["time"] + H)
        self.assertAlmostEqual(d["leg_pct"], 12.0)
        self.assertTrue(d["ok"])
        self.assertIsNone(F.find_break(c[:-1], "long"))             # no close above the swing yet
        self.assertIsNone(F.find_break(c + [dict(c[-1], time=c[-1]["time"] + H)], "long"))   # break came earlier

    def test_unconfirmed_swing_is_not_used(self):
        c = pump(112.0)
        del c[21:25]                                                # the swing has only 1 candle after it
        self.assertIsNone(F.find_break(c, "long"))

    def test_leg_of_4x_atr_is_no_setup(self):
        d = F.find_break(pump_with_leg_atr(4.0), "long")
        self.assertAlmostEqual(d["leg_atr"], 4.0, places=3)
        self.assertFalse(d["ok"])
        d = F.find_break(pump_with_leg_atr(5.2), "long")
        self.assertTrue(d["ok"])

    def test_crash_is_the_mirror(self):
        d = F.find_break(mirror(pump(112.0)), "short")
        self.assertEqual((d["swing"], d["origin"], d["extreme"]), (197.0, 200.0, 188.0))
        self.assertIsNone(F.find_break(mirror(pump(112.0)), "long"))

    def test_levels(self):
        self.assertEqual(tuple(round(x, 3) for x in F.levels("long", 100.0, 110.0)), (103.82, 102.14))
        self.assertEqual(tuple(round(x, 3) for x in F.levels("short", 113.38, 101.56)), (108.865, 110.851))

    def setup(self):
        return {"side": "long", "origin": 100.0, "extreme": 110.0}

    def test_dip_closing_below_618_is_no_entry_close_back_above_is(self):
        s = self.setup()
        self.assertIsNone(F.step_5m(s, {"time": 0, "open": 104, "high": 104.1, "low": 103.5, "close": 103.7}))
        self.assertEqual(F.step_5m(s, {"time": 0, "open": 103.7, "high": 104.0, "low": 103.5, "close": 103.9}), "entry")
        self.assertIsNone(F.step_5m(s, {"time": 0, "open": 105, "high": 105.2, "low": 104.5, "close": 105.0}))

    def test_close_below_the_leg_low_cancels(self):
        self.assertEqual(F.step_5m(self.setup(), {"time": 0, "open": 100.5, "high": 100.6, "low": 99.5, "close": 99.9}),
                         "cancel")

    def test_new_leg_high_extends_and_is_no_entry(self):
        s = self.setup()
        self.assertIsNone(F.step_5m(s, {"time": 7, "open": 109, "high": 111.0, "low": 103.0, "close": 104.0}))
        self.assertEqual((s["extreme"], s["extreme_time"]), (111.0, 7))

    def test_short_entry(self):
        s = {"side": "short", "origin": 113.38, "extreme": 101.56}                  # 61.8% = 108.865
        self.assertIsNone(F.step_5m(s, {"time": 0, "open": 108, "high": 109.0, "low": 107.9, "close": 108.9}))
        self.assertEqual(F.step_5m(s, {"time": 0, "open": 108.9, "high": 109.0, "low": 108.5, "close": 108.86}), "entry")

    def test_stop_786_capped_at_2pct(self):
        self.assertEqual(F.stop_for("long", 100.0, 98.5, 0.01), (98.4, "78.6%"))     # 98.5 x 0.999 = 98.4015 -> 98.40
        self.assertEqual(F.stop_for("long", 100.0, 97.1, 0.01), (98.0, "2% cap"))    # 97.00: 3% away -> 2%
        self.assertEqual(F.stop_for("short", 100.0, 103.0, 0.01), (102.0, "2% cap"))      # 3% away -> capped
        self.assertEqual(F.stop_for("short", 108.86, 110.851, 0.001), (110.962, "78.6%"))

    def test_us_hours(self):
        ny = ZoneInfo("America/New_York")
        self.assertTrue(F.us_hours(datetime(2026, 12, 4, 9, 30, tzinfo=ny).timestamp()))
        self.assertFalse(F.us_hours(datetime(2026, 12, 4, 16, 0, tzinfo=ny).timestamp()))
        self.assertFalse(F.us_hours(datetime(2026, 12, 5, 11, 0, tzinfo=ny).timestamp()))   # Saturday

    def test_config(self):
        c = F.load_cfg({})
        self.assertEqual((c["min_leg_atr"], c["expire_h"], c["max_stop_pct"], c["sizing"], c["risk_pct"],
                          c["start_balance"], c["leverage"], c["max_open"]), (5, 48, 0.02, "full", 0.03, 100, 15, 3))
        self.assertEqual(F.load_cfg({"FIB_SIZING": "risk", "FIB_RISK_PCT": "2"})[("sizing")], "risk")
        self.assertEqual(F.BOOKS, ("FIB 61.8 LONG", "FIB 61.8 SHORT"))


class Pegged(unittest.TestCase):
    def test_avg_body_of_24_4h_candles_from_1h(self):
        c = [{"time": T0 - (100 - i) * H, "open": 100.0, "high": 100.3, "low": 99.9,
              "close": 100.2 if i % 4 == 3 else 100.05} for i in range(100)]
        ab = F.avg_body_4h(c)                                         # each 4h candle: open 100 -> close 100.2
        self.assertAlmostEqual(ab, 0.2 / 100.2, places=6)
        self.assertIsNone(F.avg_body_4h(c[-60:]))                     # fewer than 24 complete 4h candles

    def test_config_shares_the_pegged_settings(self):
        c = F.load_cfg({})
        self.assertEqual(c["min_avg_body_pct"], 0.003)
        self.assertIn("PAXG", c["exclude_pegged"])


class ExitRules(unittest.TestCase):
    """6 Dec 2026: target capped at 5R, trail from 3R at floor(best R) - 1."""

    def test_target_for(self):
        self.assertEqual(F.target_for("long", 100.0, 2.0, 108.0, 0.01), (108.0, "leg extreme"))
        self.assertEqual(F.target_for("long", 100.0, 2.0, 130.0, 0.01), (110.0, "5R cap"))
        self.assertEqual(F.target_for("short", 100.0, 2.0, 95.0, 0.01), (95.0, "leg extreme"))
        self.assertEqual(F.target_for("short", 100.0, 2.0, 70.0, 0.01), (90.0, "5R cap"))
        self.assertEqual(F.target_for("long", 100.0, 2.0, 110.0, 0.01), (110.0, "leg extreme"))   # equal: extreme

    def test_trail_r(self):
        self.assertEqual([F.trail_r(x) for x in (0, 2.99, 3.0, 3.9, 4.0, 5.63, 7.2)], [0, 0, 3, 3, 4, 5, 7])

    def test_best_r(self):
        cs = [{"high": 103.0, "low": 99.0}, {"high": 105.7, "low": 101.0}]
        self.assertAlmostEqual(F.best_r("long", 100.0, 1.0, cs), 5.7)
        self.assertAlmostEqual(F.best_r("short", 100.0, 0.5, cs), 2.0)
        self.assertEqual(F.best_r("short", 98.0, 1.0, cs), 0.0)


class Live(unittest.TestCase):
    FIB_ENABLED = "1"
    ev = TR.Runner.ev
    SYM = "AUSDT"
    LB, SB = "FIB 61.8 LONG", "FIB 61.8 SHORT"

    def setUp(self):
        TR.Runner.setUp(self)
        self.f = self.b.fib
        self.f.ensure_books()
        self.fd.add(self.SYM, 21, 9_000_000, [])
        self.fd.add("BUSDT", 22, 5_000_000, [])
        self.r.prods = self.r.universe()
        self.fd.depth_qty = 1e9
        self.fd.request = lambda m, path, params=None: (
            {"price": str(self.fd.px[params["symbol"]])} if params and params.get("symbol")
            else [{"symbol": s, "price": str(p)} for s, p in self.fd.px.items()])

    def arm(self, sym=None, c=None):
        c = c or pump(112.0)
        d = F.find_break(c, "long")
        hour = d["break_time"]
        self.f.on_hour(hour + 9, hour, {"res": {sym or self.SYM: [d]}, "errors": 0, "n": 2})
        return hour

    def five(self, sym, hour, rows):
        """5m candles from the break hour on: rows of (open, high, low, close); returns the bar after the last."""
        cs = [{"time": hour + i * M5, "open": o, "high": h, "low": lo, "close": c}
              for i, (o, h, lo, c) in enumerate(rows)]
        bar = cs[-1]["time"] + M5
        self.b._all_px = None
        for _, run in self.f.on_5m(bar + 9, bar, {"res": {sym: cs}, "errors": 0, "n": 1}):
            run()
        return bar

    def test_break_arms_one_setup_per_coin_and_side(self):
        self.arm()
        self.assertEqual(list(self.f.st["armed"]), [f"{self.SYM}|long"])
        brk = self.ev("FIB_BREAK")[-1]
        self.assertEqual((brk["leg_origin"], brk["leg_extreme"], brk["swing"]), (100.0, 112.0, 103.0))
        self.arm()                                                       # a newer break replaces it
        self.assertEqual(self.ev("FIB_CANCEL")[-1]["reason"], "replaced by a newer break")
        self.assertEqual(len(self.f.st["armed"]), 1)

    def test_quiet_coin_is_skipped_not_armed(self):
        d = F.find_break(pump(112.0), "long")
        d["avg_body_4h_pct"] = 0.0005                                    # 0.05% average 4h body: pegged
        self.f.on_hour(d["break_time"] + 9, d["break_time"], {"res": {self.SYM: [d]}, "errors": 0, "n": 1})
        self.assertEqual(self.f.st["armed"], {})
        self.assertTrue(self.ev("FIB_SKIP")[-1]["reason"].startswith("pegged / too quiet: average 4h body 0.050%"))

    def test_own_universe_without_stablecoins(self):
        self.b.retrace = None                                            # 4H RETRACE off (the live setup)
        self.fd.add("USDCUSDT", 23, 8_000_000, [])
        self.fd.add("PAXGUSDT", 24, 7_000_000, [])
        p = self.f.prods()
        self.assertIn(self.SYM, p)
        self.assertNotIn("USDCUSDT", p)
        self.assertNotIn("PAXGUSDT", p)
        self.f.prods()
        ex = self.ev("FIB_EXCLUDED")
        self.assertEqual((len(ex), ex[0]["symbols"]), (1, ["PAXGUSDT", "USDCUSDT"]))

    def test_small_leg_is_not_armed(self):
        self.arm(c=pump_with_leg_atr(4.0))
        self.assertEqual(self.f.st["armed"], {})
        self.assertEqual(self.ev("FIB_BREAK"), [])

    def test_entry_on_close_back_above_618_then_target_exit(self):
        hour = self.arm(c=pump(111.0))                                  # leg 100 -> 111: 61.8% 104.202, 78.6% 102.354
        self.fd.px[self.SYM] = 104.3
        bar = self.five(self.SYM, hour, [(108, 108.5, 104.0, 104.1),     # dips below and closes below: no entry
                                         (104.1, 104.4, 104.0, 104.3)])  # closes back above: entry
        t = self.b.book(self.LB)["open_trade"]
        self.assertIsNotNone(t)
        self.assertEqual((t["tp"], t["strategy"], t["be_r"], t["trail"], t["trail_start_r"]),
                         (111.0, "fib618", 0, True, 3))                  # 5R (114.5) is beyond the leg high
        self.assertAlmostEqual(t["stop"], 102.25)                       # 102.354 x 0.999 = 102.2516 -> tick down
        self.assertEqual(t["extra"]["stop_basis"], "78.6%")
        self.assertAlmostEqual(t["r_entry"], t["entry"] - t["stop"])
        self.assertIn("us_hours", t["extra"])
        self.assertIn("leg_atr", t["extra"])
        d = t["extra"]["detail"]
        self.assertTrue(d.startswith("pump 11.0% ("), d)
        self.assertIn("100 -> 111, 61.8% 104.202, 78.6% 102.354 | 5m close 104.3 back above 61.8%", d)
        self.assertIn("| stop 102.25 (78.6%, 1.97%) | target 111 (3.3R, leg extreme) | trail from 3R | US hours: ", d)
        self.assertEqual(self.ev("FIB_ENTRY")[-1]["target"], 111.0)
        self.assertEqual(self.f.st["armed"], {})
        msg = next(m for m in self.sent if "ENTERED [FIB 61.8 LONG]" in m)
        self.assertIn("Target: 111", msg)
        # the target touched on a 1-minute candle: TARGET, R against the R fixed at entry
        t["risk0"] = 0.0001                                             # a moved stop must never change R
        self.fd.m1 = {self.SYM: [{"time": bar + 60, "open": 110, "high": 111.2, "low": 109.9, "close": 111.1}]}
        self.b.manage_open_trades(bar + 200)
        ex = self.ev("EXIT")[-1]
        self.assertEqual((ex["reason"], ex["exit_price"]), ("TARGET", 111.0))
        self.assertAlmostEqual(ex["r_multiple"], round((111.0 - t["entry"]) / t["r_entry"], 2))
        self.assertIsNone(self.b.book(self.LB)["open_trade"])
        with open(self.b.trades_file) as fh:
            head, row = fh.readline().strip().split(","), fh.readlines()[-1]
        self.assertEqual(head[-2:], ["leg_atr", "us_hours"])

    def test_stop_exit_no_breakeven(self):
        hour = self.arm()
        self.fd.px[self.SYM] = 104.7
        bar = self.five(self.SYM, hour, [(104.5, 104.8, 104.3, 104.7)])
        t = self.b.book(self.LB)["open_trade"]
        hi = round(t["entry"] + 2.9 * t["r_entry"], 2)                  # +2.9R: below the 3R trail start
        self.fd.m1 = {self.SYM: [{"time": bar + 60, "open": 105, "high": hi, "low": 104.9, "close": hi - 0.1},
                                 {"time": bar + 120, "open": 111, "high": 111.1, "low": 102.0, "close": 102.2}]}
        self.b.manage_open_trades(bar + 300)
        ex = self.ev("EXIT")[-1]
        self.assertEqual((ex["reason"], ex["exit_price"]), ("STOP_LOSS", t["stop"]))   # no BE, trail not started
        self.assertAlmostEqual(ex["r_multiple"], -1.0, places=2)

    def test_close_below_the_leg_low_cancels(self):
        hour = self.arm()
        self.five(self.SYM, hour, [(103, 103.2, 99.0, 99.5)])
        self.assertEqual(self.f.st["armed"], {})
        self.assertTrue(self.ev("FIB_CANCEL")[-1]["reason"].startswith("5m close beyond 100%"))
        self.assertEqual(self.b.book_trades(self.LB), [])

    def test_late_signal_is_skipped(self):
        hour = self.arm()
        self.fd.px[self.SYM] = 104.7
        self.five(self.SYM, hour, [(104.5, 104.8, 104.3, 104.7), (104.7, 105, 104.6, 104.9)])
        self.assertEqual(self.b.book_trades(self.LB), [])
        self.assertIn("before it was watched", self.ev("FIB_SKIP")[-1]["reason"])

    def test_price_past_the_cap_is_skipped(self):
        hour = self.arm()
        self.fd.px[self.SYM] = 105.0                                     # 0.29% from the 5m close 104.7
        self.five(self.SYM, hour, [(104.5, 104.8, 104.3, 104.7)])
        self.assertEqual(self.b.book_trades(self.LB), [])
        self.assertEqual(self.ev("FIB_SKIP")[-1]["symbol"], self.SYM)
        self.assertEqual(self.f.st["armed"], {})

    def test_expires_after_48h(self):
        hour = self.arm()
        self.f.expire(hour + 48 * H)
        self.assertEqual(self.ev("FIB_CANCEL")[-1]["reason"], "48 h after the break")

    def test_wide_786_stop_capped_at_2pct(self):
        c = pump(112.0)
        d = F.find_break(c, "long")
        d["origin"] = 90.0                                               # leg 90 -> 112: 78.6% 94.708, ~10% away
        hour = d["break_time"]
        self.f.on_hour(hour + 9, hour, {"res": {self.SYM: [d]}, "errors": 0, "n": 1})
        l618 = F.levels("long", 90.0, 112.0)[0]                          # 98.404
        self.fd.px[self.SYM] = 98.5
        self.five(self.SYM, hour, [(98.3, 98.6, 98.3, 98.5)])
        t = self.b.book(self.LB)["open_trade"]
        self.assertLess(98.3, l618)
        self.assertEqual(t["extra"]["stop_basis"], "2% cap")
        self.assertAlmostEqual(t["stop"], round(t["entry"] * 0.98 + 0.005, 2), delta=0.011)

    def test_full_size_then_coin_never_twice(self):
        hour = self.arm()
        self.fd.px[self.SYM] = 104.7
        self.five(self.SYM, hour, [(104.5, 104.8, 104.3, 104.7)])
        t = self.b.book(self.LB)["open_trade"]
        self.assertAlmostEqual(t["margin"], 100.0, delta=0.3)            # all free margin x 15
        self.assertIn("size: target ", t["extra"]["detail"])
        self.assertIn("(free $100.00 x 15), impact limit", t["extra"]["detail"])

    def test_risk_sizing(self):
        self.f.c["sizing"] = "risk"
        hour = self.arm()
        self.fd.px[self.SYM] = 104.7
        self.five(self.SYM, hour, [(104.5, 104.8, 104.3, 104.7)])
        t = self.b.book(self.LB)["open_trade"]
        loss = t["contracts"] * t["cv"] * (t["entry"] - t["stop"])
        self.assertAlmostEqual(loss, 3.0, delta=0.05)                    # 3% of the $100 book
        self.assertIn("leftover", self.b.book(self.LB))


class RetraceFixedStop(unittest.TestCase):
    """4 Dec 2026: 4H RETRACE stop fixed at 2% for the whole trade (RETRACE_15M_STOP=0), R fixed at entry."""
    ev = TR.Runner.ev

    def setUp(self):
        from tests import test_maxsize4h as M
        self.m = M.Live("test_lively_setup_still_arms")
        self.m.setUp()
        self.addCleanup(self.m.doCleanups)

    def test_no_15m_step_trail_on_2pct(self):
        m = self.m
        self.assertFalse(m.x.c["stop_15m"])
        bar = m.scan(["AUSDT"])
        m.fd.px["AUSDT"] = 101.5
        m.poll(bar + 60)
        t = m.b.book_trades("4H RETRACE LONG")[0]
        self.assertNotIn("stop15", t)
        self.assertTrue(t["trail"])
        self.assertAlmostEqual(t["r_entry"], t["entry"] * 0.02, delta=0.02)
        self.assertEqual(t["be_r"], 2)
        e, r = t["entry"], t["r_entry"]
        m.fd.m1 = {"AUSDT": [{"time": bar + 120, "open": e, "high": e + 3.2 * r, "low": e, "close": e + 3 * r},
                             {"time": bar + 180, "open": e + 3 * r, "high": e + 3 * r, "low": e + 1.5 * r,
                              "close": e + 1.6 * r}]}
        m.b.manage_open_trades(bar + 300)
        ex = [kw for typ, kw in m.events if typ == "EXIT"][-1]
        self.assertEqual(ex["reason"], "TRAIL_STOP")                    # 3R reached: stop at 2R (1R behind)
        self.assertAlmostEqual(ex["r_multiple"], 2.0, delta=0.02)
        self.assertEqual([kw for typ, kw in m.events if typ == "STOP_SET"], [])


if __name__ == "__main__":
    unittest.main()

    # ---- 6 Dec 2026: capped target and trail ----
    def big_long(self):
        """Leg 100 -> 130 (61.8% 111.46): entry 111.5, stop capped at 2% (109.27), 5R = 122.6 < 130."""
        hour = self.arm(c=pump(130.0))
        self.fd.px[self.SYM] = 111.5
        bar = self.five(self.SYM, hour, [(111.3, 111.6, 111.3, 111.5)])
        return bar, self.b.book(self.LB)["open_trade"]

    def test_target_capped_at_5r(self):
        bar, t = self.big_long()
        r = t["entry"] - t["stop"]
        self.assertAlmostEqual(t["r_entry"], r)
        self.assertEqual(t["extra"]["target_basis"], "5R cap")
        self.assertAlmostEqual(t["tp"], t["entry"] + 5 * r, delta=0.011)
        self.assertIn("(5.0R, 5R cap) | trail from 3R", t["extra"]["detail"])
        self.assertEqual(self.ev("FIB_ENTRY")[-1]["target_basis"], "5R cap")

    def test_trail_from_3r_then_trail_stop(self):
        bar, t = self.big_long()
        e, r, s0 = t["entry"], t["r_entry"], t["stop"]
        m = lambda k, hi, lo: {"time": bar + 60 * k, "open": lo, "high": hi, "low": lo, "close": lo}  # noqa: E731
        self.fd.m1 = {self.SYM: [m(1, e + 2.9 * r, e + 0.5 * r),          # 2.9R: nothing (no breakeven)
                                 m(2, e + 3.4 * r, e + 2.5 * r),          # 3.4R: stop -> +2R
                                 m(3, e + 4.2 * r, e + 3.5 * r),          # 4.2R: stop -> +3R
                                 m(4, e + 3.6 * r, e + 2.5 * r)]}         # back through +3R: TRAIL_STOP
        self.b.manage_open_trades(bar + 60 * 2 + 1)
        self.assertEqual((t["stop"], t["trail_r"]), (s0, 0))
        self.b.manage_open_trades(bar + 60 * 3 + 1)
        self.assertAlmostEqual(t["stop"], e + 2 * r, delta=0.011)
        tr = self.ev("TRAIL")
        self.assertEqual((len(tr), tr[-1]["best_r"], tr[-1]["locked_r"], tr[-1]["book"]), (1, 3.4, 2, self.LB))
        self.b.manage_open_trades(bar + 60 * 4 + 1)
        self.assertAlmostEqual(t["stop"], e + 3 * r, delta=0.011)
        self.assertEqual(self.ev("TRAIL")[-1]["best_r"], 4.2)
        self.assertEqual(t["orig_stop"], s0)
        self.b.manage_open_trades(bar + 60 * 5 + 1)
        ex = self.ev("EXIT")[-1]
        self.assertEqual(ex["reason"], "TRAIL_STOP")
        self.assertAlmostEqual(ex["r_multiple"], 3.0, delta=0.01)

    def test_target_5r_touched(self):
        bar, t = self.big_long()
        self.fd.m1 = {self.SYM: [{"time": bar + 60, "open": 112, "high": t["tp"] + 0.1, "low": 112, "close": 112}]}
        self.b.manage_open_trades(bar + 200)
        ex = self.ev("EXIT")[-1]
        self.assertEqual((ex["reason"], ex["exit_price"]), ("TARGET", t["tp"]))
        self.assertAlmostEqual(ex["r_multiple"], 5.0, delta=0.01)

    def old_style(self, t):
        """A trade as opened before 6 Dec: target the leg's extreme, no trail."""
        t.update(tp=t["extra"]["leg_extreme"], trail=False, trail_start_r=0)
        t.pop("exit_rules")
        t.pop("best_r")

    def test_upgrade_open_trade_past_new_stop_exits_at_market(self):
        bar, t = self.big_long()                                        # like QUSDT: best 5.63R, now 3.2R
        self.old_style(t)
        e, r = t["entry"], t["r_entry"]
        self.fd.m1 = {self.SYM: [{"time": bar + 60, "open": e, "high": e + 5.63 * r, "low": e, "close": e + 5 * r},
                                 {"time": bar + 120, "open": e, "high": e + 4 * r, "low": e + 3.1 * r,
                                  "close": e + 3.2 * r}]}
        self.fd.px[self.SYM] = round(e + 3.2 * r, 2)
        self.f.upgrade_open(bar + 181)
        up = self.ev("FIB_EXIT_RULES")[-1]
        self.assertEqual((up["best_r"], up["trail_r"], up["orig_target"]), (5.63, 5, 130.0))
        self.assertAlmostEqual(up["target"], e + 5 * r, delta=0.011)
        self.assertAlmostEqual(up["stop"], e + 4 * r, delta=0.011)
        self.assertEqual(self.ev("TRAIL")[-1]["locked_r"], 4)
        ex = self.ev("EXIT")[-1]
        self.assertEqual((ex["reason"], ex["exit_price"]), ("TRAIL_STOP", self.fd.px[self.SYM]))
        self.assertAlmostEqual(ex["r_multiple"], 3.2, delta=0.01)
        self.assertIsNone(self.b.book(self.LB)["open_trade"])

    def test_upgrade_open_trade_keeps_running(self):
        bar, t = self.big_long()
        self.old_style(t)
        e, r = t["entry"], t["r_entry"]
        self.fd.m1 = {self.SYM: [{"time": bar + 60, "open": e, "high": e + 3.5 * r, "low": e, "close": e + 3.2 * r}]}
        self.fd.px[self.SYM] = round(e + 3.2 * r, 2)
        self.f.upgrade_open(bar + 121)
        self.assertIs(self.b.book(self.LB)["open_trade"], t)
        self.assertEqual((t["trail"], t["trail_r"], t["exit_rules"], t["best_r"]), (True, 3, 2, 3.5))
        self.assertAlmostEqual(t["stop"], e + 2 * r, delta=0.011)
        self.f.upgrade_open(bar + 122)                                   # once only
        self.assertEqual(len(self.ev("FIB_EXIT_RULES")), 1)

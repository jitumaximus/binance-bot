"""8 Dec 2026: the NSE4 books (nse4.py): 1H BREAKOUT, 1H BREAKDOWN, 2H RSI SHORT, 2H RSI LONG.
Per book: an entry, a skip, a 2.5% stop capped at 2%, breakeven, trail, the 2R target (1H books) and the daily loss
limit. No network: the fake Binance client of tests/test_rsi1h.py."""
import csv
import os
import sys
import unittest
from datetime import datetime
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import nse4 as N  # noqa: E402
from tests import test_rsi1h as TR  # noqa: E402

IST, NY = ZoneInfo("Asia/Kolkata"), ZoneInfo("America/New_York")
H, M5, M15 = 3600, 300, 900


def c(t, o, h, lo, cl):
    return {"time": t, "open": o, "high": h, "low": lo, "close": cl, "volume": 1.0}


class Rules(unittest.TestCase):
    def test_day_starts_at_the_us_open_dst_aware(self):
        winter = datetime(2026, 12, 8, 21, 0, tzinfo=IST).timestamp()
        self.assertEqual(datetime.fromtimestamp(N.us_day_start(winter), IST).strftime("%d %H:%M"), "08 20:00")
        early = datetime(2026, 12, 8, 19, 59, tzinfo=IST).timestamp()            # before the open: yesterday's day
        self.assertEqual(datetime.fromtimestamp(N.us_day_start(early), IST).strftime("%d %H:%M"), "07 20:00")
        summer = datetime(2026, 7, 1, 19, 5, tzinfo=IST).timestamp()
        self.assertEqual(datetime.fromtimestamp(N.us_day_start(summer), IST).strftime("%d %H:%M"), "01 19:00")
        self.assertEqual(N.us_day_key(winter), "2026-12-08")
        self.assertEqual(N.us_day_key(early), "2026-12-07")

    def test_body_range_within_1pct_only(self):
        c1 = [c(0, 100.0, 103.0, 98.0, 100.5), c(H, 100.5, 101.0, 99.0, 100.2), c(2 * H, 100.2, 102.0, 99.5, 100.9)]
        r = N.body_range(c1)
        self.assertEqual((r["low"], r["high"], r["wick_low"], r["wick_high"]), (100.0, 100.9, 98.0, 103.0))
        self.assertAlmostEqual(r["pct"], 0.009)
        c1[2]["close"] = 101.2                                                    # bodies span 1.2%: no range
        self.assertIsNone(N.body_range(c1))
        self.assertAlmostEqual(N.range_pct(c1), 0.012)

    def test_stop_capped_at_2pct_and_widened_to_min(self):
        # 2.5% away (1 tick beyond the candle) -> capped at 2%
        self.assertEqual(N.stop_for("short", 102.49, 100.0, 0.01, 0.005, 0.02), (102.0, 102.5, "2% cap"))
        self.assertEqual(N.stop_for("long", 97.51, 100.0, 0.01, 0.0, 0.02), (98.0, 97.5, "2% cap"))
        # 0.2% away -> widened to 0.5% (RSI books)
        self.assertEqual(N.stop_for("short", 100.19, 100.0, 0.01, 0.005, 0.02), (100.5, 100.2, "min 0.5%"))
        self.assertEqual(N.stop_for("long", 99.81, 100.0, 0.01, 0.005, 0.02), (99.5, 99.8, "min 0.5%"))
        self.assertEqual(N.stop_for("long", 99.01, 100.0, 0.01, 0.005, 0.02), (99.0, 99.0, "candle"))

    def test_trend_day_check(self):
        self.assertEqual(N.open_at_extreme("long", 100.0, 103.0, 99.95)[0], True)     # open 0.05% above the low
        self.assertEqual(N.open_at_extreme("long", 100.0, 103.0, 99.8)[0], False)
        self.assertEqual(N.open_at_extreme("short", 100.0, 100.1, 97.0)[0], True)
        self.assertEqual(N.open_at_extreme("short", 100.0, 100.2, 97.0)[0], False)

    def test_arming_and_4h_bodies_from_2h(self):
        self.assertEqual([N.arm_side(x) for x in (70.0, 70.1, 50, 30.0, 29.9, None)],
                         [None, "short", None, None, "long", None])
        c2 = [c(i * 7200, 100.0, 100.3, 99.9, 100.2 if i % 2 else 100.05) for i in range(60)]
        self.assertAlmostEqual(N.avg_body_4h(c2), 0.2 / 100.2, places=6)
        self.assertIsNone(N.avg_body_4h(c2[-40:]))

    def test_daily_limit(self):
        bk = {"balance": 50.0, "us_day": {"start": 100.0}}
        self.assertTrue(N.daily_limit_hit(bk))
        bk["balance"] = 50.01
        self.assertFalse(N.daily_limit_hit(bk))
        self.assertFalse(N.daily_limit_hit({"balance": 1.0}))

    def test_config(self):
        cf = N.load_cfg({})
        self.assertEqual((cf["leverage"], cf["start_balance"], cf["max_open"], cf["top_n"], cf["max_stop_pct"],
                          cf["rsi_min_stop_pct"], cf["range_pct"], cf["be_r"], cf["trail_start_r"], cf["rr"],
                          cf["daily_loss"], cf["short_window"], cf["long_window"], cf["cooldown_short_min"]),
                         (5, 100, 3, 400, 0.02, 0.005, 0.01, 1, 3, 2, 0.5, 45, 120, 30))
        self.assertEqual(N.BOOKS, ("1H BREAKOUT", "1H BREAKDOWN", "2H RSI SHORT", "2H RSI LONG"))


class Live(unittest.TestCase):
    NSE4_ENABLED = "1"
    ev = TR.Runner.ev

    def setUp(self):
        saved = N.RETIRED
        N.RETIRED = ()                                   # these tests trade the books (retired 15 Dec 2026)
        self.addCleanup(lambda: setattr(N, "RETIRED", saved))
        TR.Runner.setUp(self)
        self.n = self.b.nse4
        self.n.ensure_books()
        for i, (s, v) in enumerate((("AUSDT", 9_000_000), ("BUSDT", 5_000_000), ("USDCUSDT", 50_000_000))):
            self.fd.add(s, 41 + i, v, [])
        self.n.st["universe"] = {"day": "x", "symbols": ["AUSDT", "BUSDT"]}
        self.fd.depth_qty = 1e9
        self.fd.request = lambda m, path, params=None: (
            {"price": str(self.fd.px[params["symbol"]])} if params and params.get("symbol")
            else [{"symbol": s, "price": str(p)} for s, p in self.fd.px.items()])

    # ---- helpers ----
    def rsi_entry(self, side, px_shift=0.0, rsi=None):
        tf, win = (M5, 45) if side == "short" else (M15, 120)
        end = TR.T0 + tf
        cands, sig = TR.find_signal(side, tf, win, end)
        self.n.st["arms"] = {"AUSDT": {"side": side, "rsi": rsi or (75.0 if side == "short" else 25.0),
                                       "candle": TR.T0 - 7200, "vol24h": 9e6}}
        self.fd.px = {"AUSDT": sig["div_close"] + px_shift, "BUSDT": 1.0}
        self.n.on_div(end + 8, side, end, {"AUSDT": cands})
        return end, sig

    def manage(self, t, rows, at):
        self.fd.m1 = {t["symbol"]: [c(t["last_checked"] + 60 * (k + 1), *r) for k, r in enumerate(rows)]}
        self.b.manage_open_trades(at)

    def rows(self):
        with open(os.path.join(self.b.cfg["data_dir"], "candidates.csv")) as fh:
            return list(csv.DictReader(fh))

    def bo_setup(self, side, trend=True, wick=None, c15_colour_ok=True):
        """A 1% range 100.0-100.8 (bodies), wicks 99.6-101.2; price breaks it at minute 12 of a 15m candle."""
        b15 = TR.T0
        now = b15 + 12 * 60
        self.n.st["ranges"] = {"AUSDT": {"high": 100.8, "low": 100.0, "wick_high": wick or 101.2,
                                         "wick_low": wick or 99.6, "pct": 0.008, "from": b15 - 3 * H,
                                         "to": b15 - H, "vol24h": 9e6}}
        px = 101.0 if side == "long" else 99.8
        o15 = (100.9 if c15_colour_ok else 101.05) if side == "long" else (99.9 if c15_colour_ok else 99.7)
        self.fd.c15 = {"AUSDT": [c(b15, o15, max(o15, px), min(o15, px), px)]}
        ds = N.us_day_start(now)
        d_open = (99.0 if trend else 100.5) if side == "long" else (101.5 if trend else 100.5)
        lo, hi = (99.0, 101.0) if side == "long" else (99.8, 101.5)
        self.fd.c5 = {"AUSDT": [c(ds + k * M5, d_open if k == 0 else 100.0, hi, lo, 100.0)
                                for k in range(int((now - ds) // M5) + 1)]}
        self.fd.px = {"AUSDT": px, "BUSDT": 1.0}
        self.n.check_breakouts(now, b15)
        return now

    # ---- 2H RSI SHORT ----
    def test_rsi_short_entry_trails_no_target(self):
        end, sig = self.rsi_entry("short")
        t = self.b.book("2H RSI SHORT")["open_trade"]
        self.assertIsNotNone(t)
        self.assertEqual((t["side"], t["strategy"], t["strategy_name"], t["tp"], t["trail"], t["be_r"],
                          t["trail_start_r"], t["leverage"]), ("short", "nse4", "2H RSI SHORT", None, True, 1, 3, 5))
        self.assertAlmostEqual(t["margin"], 100.0, delta=0.6)                    # all free margin x 5
        self.assertGreaterEqual(t["stop"] - t["entry"], t["entry"] * 0.005 - 0.011)
        self.assertLessEqual(t["stop"] - t["entry"], t["entry"] * 0.02 + 0.011)
        self.assertIn("us_hours", t["extra"])
        d = t["extra"]["detail"]
        self.assertTrue(d.startswith("2H RSI 75.0 (2h candle "), d)
        self.assertIn("-> bearish divergence | trailing, no target | stop ", d)
        self.assertIn("no target: BE 1R, trail from 3R | US hours: ", d)
        self.assertEqual(self.ev("NSE4_ENTRY")[-1]["trail"], True)
        r = self.rows()[-1]
        self.assertEqual((r["book"], r["taken"], r["arm_rsi"], r["rank_by"]), ("2H RSI SHORT", "yes", "75.0", "2h RSI"))
        self.assertTrue(r["entry_check"].endswith(f"< open {sig['div_open']:g}"))
        msg = next(m for m in self.sent if "ENTERED [2H RSI SHORT]" in m)
        self.assertIn("Target: none - stop to entry at 1R, trailing in whole R from 3R", msg)

    def test_rsi_short_skip_entry_check_and_cooldown(self):
        end, sig = self.rsi_entry("short", px_shift=0)
        t = self.b.book("2H RSI SHORT")["open_trade"]
        self.b.close_trade(t, {"reason": "STOP_LOSS", "price": t["stop"], "ts": end + 600, "estimated": True})
        self.n.on_div(end + 900, "short", end, {"AUSDT": TR.find_signal("short", M5, 45, end)[0]})
        self.assertEqual(self.ev("NSE4_SKIP")[-1]["reason"][:9], "cooldown:")
        self.assertEqual(self.rows()[-1]["reason"], "cooldown")
        self.n.st["cooldown"] = {}
        self.fd.px["AUSDT"] = sig["div_open"] + 0.01                             # not below the red candle's open
        self.n.on_div(end + 900, "short", end, {"AUSDT": TR.find_signal("short", M5, 45, end)[0]})
        self.assertIn("entry check: price", self.ev("NSE4_SKIP")[-1]["reason"])
        self.assertEqual(self.rows()[-1]["reason"], "entry check")
        self.assertEqual(self.b.book_trades("2H RSI SHORT"), [])

    def test_rsi_short_25pct_stop_capped_at_2pct(self):
        self.fd.px = {"AUSDT": 100.0}
        self.n.st["arms"] = {"AUSDT": {"side": "short", "rsi": 80.0, "candle": 0}}
        sig = {"side": "short", "symbol": "AUSDT", "rsi2h": 80.0, "arm_candle": 0, "div_open": 100.5,
               "stop_ref": 102.49, "detail": "red ...", "rsi_ref": 80, "rsi_div": 70, "rsi_gap": 10,
               "div_time": 0, "ref_time": 0}
        self.assertIsNone(self.n.enter_rsi(sig, TR.T0, {"rank": 1}))
        t = self.b.book("2H RSI SHORT")["open_trade"]
        self.assertEqual(t["extra"]["stop_basis"], "2% cap")
        self.assertAlmostEqual(t["stop"], 102.0, delta=0.011)
        self.assertIn("stop 102: the candle stop 102.5 (2.50%) capped at 2%", t["extra"]["detail"])

    def test_rsi_short_breakeven_then_trail(self):
        end, _ = self.rsi_entry("short")
        t = self.b.book("2H RSI SHORT")["open_trade"]
        e, r, s0 = t["entry"], t["r_entry"], t["stop"]
        self.manage(t, [(e, e, e - 1.2 * r, e - r)], end + 200)                 # 1.2R: stop to entry
        self.assertTrue(t["be_moved"])
        self.assertAlmostEqual(t["stop"], e, delta=t["tick"] * 1.01)
        self.manage(t, [(e - 0.5 * r, e - 0.5 * r, e - 3.3 * r, e - 3 * r)], end + 400)   # 3.3R: stop to +2R
        self.assertEqual(t["trail_r"], 3)
        self.assertAlmostEqual(t["stop"], e - 2 * r, delta=t["tick"] * 1.01)
        self.assertEqual(t["orig_stop"], s0)
        self.manage(t, [(e - 2.5 * r, e - 1.5 * r, e - 2.5 * r, e - 1.8 * r)], end + 600)
        ex = self.ev("EXIT")[-1]
        self.assertEqual(ex["reason"], "TRAIL_STOP")
        self.assertAlmostEqual(ex["r_multiple"], 2.0, delta=0.02)
        with open(self.b.trades_file) as fh:
            rows = list(csv.DictReader(fh))
        self.assertIn(rows[-1]["us_hours"], ("True", "False"))
        self.assertEqual(rows[-1]["strategy"], "2H RSI SHORT")

    def test_rsi_short_daily_loss_limit(self):
        bk = self.b.book("2H RSI SHORT")
        bk["balance"] = 49.0
        bk["us_day"] = {"key": N.us_day_key(TR.T0), "start": 100.0}
        self.rsi_entry("short")
        self.assertEqual(self.b.book_trades("2H RSI SHORT"), [])
        self.assertTrue(self.ev("NSE4_SKIP")[-1]["reason"].startswith("daily loss limit: balance $49.00"))
        self.assertEqual(self.rows()[-1]["reason"], "daily loss limit")

    def test_daily_loss_limit_notice_once_and_reset_at_the_us_open(self):
        end, _ = self.rsi_entry("short")
        t = self.b.book("2H RSI SHORT")["open_trade"]
        bk = self.b.book("2H RSI SHORT")
        bk["us_day"] = {"key": "x", "start": 200.0, "hit": False}                # balance 100 = -50%
        self.b.close_trade(t, {"reason": "STOP_LOSS", "price": t["stop"], "ts": end + 60, "estimated": True})
        self.assertEqual(len(self.ev("NSE4_DAILY_LIMIT")), 1)
        self.assertTrue(any("daily loss limit (50%) reached" in m for m in self.sent))
        self.n.roll_day(end + 86400)                                              # next US open: a new day
        self.assertAlmostEqual(bk["us_day"]["start"], bk["balance"])
        self.assertFalse(N.daily_limit_hit(bk))

    # ---- 2H RSI LONG ----
    def test_rsi_long_entry_be_and_trail(self):
        end, sig = self.rsi_entry("long")
        t = self.b.book("2H RSI LONG")["open_trade"]
        self.assertIsNotNone(t)
        self.assertEqual((t["side"], t["tp"], t["trail"], t["be_r"]), ("long", None, True, 1))
        self.assertIn("-> bullish divergence | trailing, no target", t["extra"]["detail"])
        e, r = t["entry"], t["r_entry"]
        self.manage(t, [(e, e + 1.1 * r, e, e + r)], end + 1000)
        self.assertAlmostEqual(t["stop"], e, delta=t["tick"] * 1.01)
        self.manage(t, [(e, e + 4.2 * r, e + r, e + 4 * r)], end + 1200)
        self.assertEqual(t["trail_r"], 4)
        self.assertAlmostEqual(t["stop"], e + 3 * r, delta=t["tick"] * 1.01)
        self.manage(t, [(e + 4 * r, e + 4 * r, e + 0.5 * r, e + r)], end + 1400)
        ex = self.ev("EXIT")[-1]
        self.assertEqual(ex["reason"], "TRAIL_STOP")
        self.assertAlmostEqual(ex["r_multiple"], 3.0, delta=0.05)

    def test_rsi_long_skip_entry_check_and_no_cooldown(self):
        end = TR.T0 + M15
        cands, sig = TR.find_signal("long", M15, 120, end)
        self.n.st["arms"] = {"AUSDT": {"side": "long", "rsi": 25.0, "candle": 0}}
        self.fd.px = {"AUSDT": sig["div_open"]}                                  # not above the green candle's open
        self.n.on_div(end + 8, "long", end, {"AUSDT": cands})
        self.assertEqual(self.b.book_trades("2H RSI LONG"), [])
        self.assertIn("not above the green candle's body low", self.ev("NSE4_SKIP")[-1]["reason"])

    def test_rsi_long_stop_capped_and_daily_limit(self):
        self.fd.px = {"AUSDT": 100.0}
        sig = {"side": "long", "symbol": "AUSDT", "rsi2h": 22.0, "arm_candle": 0, "div_open": 99.5,
               "stop_ref": 97.51, "detail": "green ...", "rsi_ref": 20, "rsi_div": 30, "rsi_gap": 10,
               "div_time": 0, "ref_time": 0}
        bk = self.b.book("2H RSI LONG")
        bk["us_day"], bk["balance"] = {"start": 100.0}, 50.0
        self.assertEqual(self.n.enter_rsi(sig, TR.T0, {"rank": 1})[1], "daily loss limit")
        bk["balance"] = 100.0
        self.assertIsNone(self.n.enter_rsi(sig, TR.T0, {"rank": 1}))
        t = bk["open_trade"]
        self.assertEqual(t["extra"]["stop_basis"], "2% cap")
        self.assertAlmostEqual(t["stop"], 98.0, delta=0.011)

    def test_most_extreme_rsi_first(self):
        end = TR.T0 + M5
        cands, sig = TR.find_signal("short", M5, 45, end)
        self.n.st["arms"] = {"AUSDT": {"side": "short", "rsi": 75.0, "candle": 0},
                             "BUSDT": {"side": "short", "rsi": 88.0, "candle": 0}}
        self.fd.px = {"AUSDT": sig["div_close"], "BUSDT": sig["div_close"]}
        self.n.on_div(end + 8, "short", end, {"AUSDT": cands, "BUSDT": cands})
        self.assertEqual([s["symbol"] for s in self.ev("NSE4_SIGNAL")], ["BUSDT", "AUSDT"])
        self.assertEqual(self.b.book("2H RSI SHORT")["open_trade"]["symbol"], "BUSDT")

    # ---- 1H BREAKOUT ----
    def test_breakout_trend_day_trails(self):
        self.bo_setup("long", trend=True)
        t = self.b.book("1H BREAKOUT")["open_trade"]
        self.assertIsNotNone(t)
        self.assertEqual((t["side"], t["tp"], t["trail"], t["be_r"], t["extra"]["trend_day"]),
                         ("long", None, True, 1, "yes"))
        self.assertAlmostEqual(t["stop"], 99.59, delta=0.011)                     # 1 tick below the wicks' low
        d = t["extra"]["detail"]
        self.assertTrue(d.startswith("BREAKOUT 1H range 100-100.8 (0.80%, bodies; wicks 99.6-101.2;"), d)
        self.assertIn("(green so far) | rank 1 (highest 24h volume first) | day open 99 (09:30 New York) ≈ low (0.00%) "
                      "→ trailing, no target", d)
        r = self.rows()[-1]
        self.assertEqual((r["book"], r["check"], r["taken"], r["candle_colour"], r["trend_day"]),
                         ("1H BREAKOUT", "15m min 12", "yes", "green", "yes"))

    def test_breakout_not_trend_day_2r_target_be_then_target(self):
        now = self.bo_setup("long", trend=False)
        t = self.b.book("1H BREAKOUT")["open_trade"]
        e, r = t["entry"], t["r_entry"]
        self.assertEqual((t["trail"], t["extra"]["trend_day"]), (False, "no"))
        self.assertAlmostEqual(t["tp"], e + 2 * r, delta=0.011)
        self.assertIn("day open 100.5 vs day low 99: 1.49% → 2R target", t["extra"]["detail"])
        self.assertIn("→ 2R target", t["extra"]["detail"])
        self.manage(t, [(e, e + 1.1 * r, e, e + r)], now + 200)                 # breakeven at 1R
        self.assertAlmostEqual(t["stop"], e, delta=0.011)
        self.manage(t, [(e + r, e + 2.1 * r, e + r, e + 2 * r)], now + 400)
        ex = self.ev("EXIT")[-1]
        self.assertEqual(ex["reason"], "TARGET")
        self.assertAlmostEqual(ex["r_multiple"], 2.0, delta=0.02)

    def test_breakout_skip_red_15m_candle(self):
        self.bo_setup("long", c15_colour_ok=False)
        self.assertEqual(self.b.book_trades("1H BREAKOUT"), [])
        r = self.rows()[-1]
        self.assertEqual((r["reason"], r["candle_colour"]), ("15m colour", "red"))

    def test_breakout_range_over_1pct_is_not_a_range(self):
        hour = TR.T0
        c1 = [c(hour - 3 * H, 100.0, 100.5, 99.5, 100.4), c(hour - 2 * H, 100.4, 100.9, 100.1, 100.6),
              c(hour - H, 100.6, 101.3, 100.5, 101.2)]                           # bodies 100.0-101.2: 1.2%
        self.n.on_hour(hour + 9, hour, {"res": {"AUSDT": {"c1": c1}}, "errors": 0, "n": 1}, False)
        self.assertEqual(self.n.st["ranges"], {})
        c1[-1]["close"] = 100.9
        self.n.on_hour(hour + 9, hour, {"res": {"AUSDT": {"c1": c1}}, "errors": 0, "n": 1}, False)
        self.assertEqual(list(self.n.st["ranges"]), ["AUSDT"])
        self.assertEqual(self.ev("NSE4_RANGE")[-1]["range_pct"], 0.9)

    def test_breakout_wide_wick_stop_capped_at_2pct(self):
        self.bo_setup("long", wick=98.49)                                         # 1 tick below = 98.48: 2.5%
        t = self.b.book("1H BREAKOUT")["open_trade"]
        self.assertEqual(t["extra"]["stop_basis"], "2% cap")
        self.assertAlmostEqual(t["stop"], t["entry"] * 0.98, delta=0.011)

    def test_breakout_daily_loss_limit_and_busy_rows(self):
        bk = self.b.book("1H BREAKOUT")
        bk["us_day"], bk["balance"] = {"start": 100.0}, 40.0
        self.bo_setup("long")
        self.assertEqual(self.b.book_trades("1H BREAKOUT"), [])
        r = self.rows()[-1]
        # 15 Dec 2026: with alerts on, a busy book's break is still checked (15m colour) and alerted
        self.assertEqual((r["reason"], r["candle_colour"]), ("daily loss limit", "green"))
        self.n.alerts.flush(force=True)                 # 16 Dec 2026: a scan is written at flush
        al = list(csv.DictReader(open(os.path.join(self.b.cfg["data_dir"], "alerts.csv"))))
        self.assertEqual((al[-1]["strategy"], al[-1]["side"], al[-1]["symbol"]), ("1H BREAKOUT", "LONG", "AUSDT"))

    # ---- 1H BREAKDOWN ----
    def test_breakdown_trend_day_entry_trail(self):
        now = self.bo_setup("short", trend=True)
        t = self.b.book("1H BREAKDOWN")["open_trade"]
        self.assertIsNotNone(t)
        self.assertEqual((t["side"], t["tp"], t["trail"]), ("short", None, True))
        self.assertAlmostEqual(t["stop"], 101.21, delta=0.011)                    # 1 tick above the wicks' high
        self.assertTrue(t["extra"]["detail"].startswith("BREAKDOWN 1H range 100-100.8"))
        e, r = t["entry"], t["r_entry"]
        self.manage(t, [(e, e, e - 3.2 * r, e - 3 * r)], now + 200)
        self.assertEqual(t["trail_r"], 3)
        self.assertAlmostEqual(t["stop"], e - 2 * r, delta=0.011)

    def test_breakdown_not_trend_day_target_and_cap(self):
        self.bo_setup("short", trend=False, wick=101.81)                          # 1 tick above = 101.82: ~2.02%+
        t = self.b.book("1H BREAKDOWN")["open_trade"]
        self.assertEqual((t["trail"], t["extra"]["stop_basis"]), (False, "2% cap"))
        self.assertAlmostEqual(t["tp"], t["entry"] - 2 * t["r_entry"], delta=0.011)

    def test_breakdown_daily_limit(self):
        bk = self.b.book("1H BREAKDOWN")
        bk["us_day"], bk["balance"] = {"start": 100.0}, 30.0
        self.bo_setup("short")
        self.assertEqual(self.b.book_trades("1H BREAKDOWN"), [])
        self.assertEqual(self.rows()[-1]["reason"], "daily loss limit")

    # ---- universe, wiring ----
    def test_universe_top_n_by_previous_utc_day_quote_volume(self):
        day0 = TR.T0 - 86400
        qv = {"AUSDT": 1e6, "BUSDT": 3e6, "USDCUSDT": 9e9}
        self.fd.request = lambda m, path, params=None: [[day0 * 1000, 0, 0, 0, 0, 0, 0, str(qv[params["symbol"]])]]
        self.n.c["top_n"] = 1
        u = self.n.build_universe(TR.T0 + 120)
        self.assertEqual(u["symbols"], ["BUSDT"])                                 # USDC excluded as pegged
        self.assertIn("USDCUSDT", u["pegged"])

    def test_quiet_coin_not_armed_nor_ranged(self):
        hour = TR.T0
        c1 = [c(hour - k * H, 100.0, 100.1, 99.9, 100.01) for k in (3, 2, 1)]
        job = {"res": {"AUSDT": {"c1": c1, "rsi": 80.0, "rsi_candle": hour - 7200, "body4h": 0.0005},
                       "BUSDT": {"c1": c1, "rsi": 80.0, "rsi_candle": hour - 7200, "body4h": 0.01}}, "errors": 0, "n": 2}
        self.n.on_hour(hour + 9, hour, job, True)
        self.assertEqual(list(self.n.st["arms"]), ["BUSDT"])
        self.assertEqual(list(self.n.st["ranges"]), ["BUSDT"])
        self.assertIn("AUSDT", self.n.st["quiet"])
        self.assertEqual(self.ev("NSE4_ARMED")[-1]["rsi_2h"], 80.0)

    def test_books_enabled_and_old_strategies_off(self):
        on = self.b.enabled_books()
        for n in N.BOOKS:
            self.assertIn(n, on)
        self.assertFalse(self.b.cfg["enable_short"] or self.b.cfg["enable_breakout"])
        self.assertFalse(self.b.cfg["enable_fib"])


if __name__ == "__main__":
    unittest.main()


class LiveAlerts(unittest.TestCase):
    """15 Dec 2026: manual-trading alerts of the four books (alerts.py)."""
    NSE4_ENABLED = "1"
    ev = TR.Runner.ev
    setUp = Live.setUp
    rsi_entry = Live.rsi_entry

    def test_rsi_signal_alert_even_when_book_full_and_grouped_telegram(self):
        bk = self.b.book("2H RSI SHORT")
        bk["us_day"], bk["balance"] = {"start": 100.0}, 40.0         # daily loss limit: no paper trade
        sent = []
        self.n.alerts.send = sent.append
        end, sig = self.rsi_entry("short")
        self.assertEqual(self.b.book_trades("2H RSI SHORT"), [])
        self.n.alerts.flush(force=True)                 # 16 Dec 2026: a scan is written at flush
        al = list(csv.DictReader(open(os.path.join(self.b.cfg["data_dir"], "alerts.csv"))))
        a = al[-1]
        self.assertEqual((a["strategy"], a["side"], a["symbol"], a["target"]), ("2H RSI SHORT", "SHORT", "AUSDT", ""))
        self.assertGreaterEqual(float(a["stop_pct"]), 0.5)          # the RSI minimum stop
        self.assertLessEqual(float(a["stop_pct"]), 2.0)             # the 2% cap
        self.assertIn("notional", a["size_note"])
        self.n.alerts.flush(force=True)
        self.assertEqual(len(sent), 1)
        self.assertIn("ALERT 2H RSI SHORT", sent[0])
        st = __import__("json").load(open(os.path.join(self.b.cfg["data_dir"], "alerts_status.json")))
        self.assertEqual(st[a["id"]]["status"], "fresh")


    def test_outcome_tracking_off_by_default(self):
        """17 Dec 2026: no 1m klines for alert outcomes unless NSE4_ALERT_OUTCOMES=1; alerts still go out"""
        self.assertFalse(self.n.outcomes_on)
        calls = []
        self.n.outcome_tick = lambda now: calls.append(now)
        self.n.alert_tick(10_000.0)
        self.n.alert_tick(10_400.0)
        self.assertEqual(calls, [])
        self.n.outcomes_on = True
        self.n.alert_tick(10_800.0)
        self.assertEqual(len(calls), 1)


class Retired(unittest.TestCase):
    """15 Dec 2026: the four books are retired: no paper trades, open ones closed at the next start, alerts go on."""
    NSE4_ENABLED = "1"
    ev = TR.Runner.ev
    rsi_entry = Live.rsi_entry

    def setUp(self):
        TR.Runner.setUp(self)
        self.n = self.b.nse4
        self.n.ensure_books()
        for i, (s, v) in enumerate((("AUSDT", 9_000_000), ("BUSDT", 5_000_000))):
            self.fd.add(s, 41 + i, v, [])
        self.n.st["universe"] = {"day": "x", "symbols": ["AUSDT", "BUSDT"]}
        self.fd.depth_qty = 1e9
        self.fd.request = lambda m, path, params=None: (
            {"price": str(self.fd.px[params["symbol"]])} if params and params.get("symbol")
            else [{"symbol": s, "price": str(p)} for s, p in self.fd.px.items()])

    def test_default_all_four_retired_signal_alerted_not_traded(self):
        self.assertEqual(N.RETIRED, N.BOOKS)
        self.assertEqual(self.n.busy("2H RSI SHORT", "AUSDT")[1], "book retired")
        end, sig = self.rsi_entry("short")
        self.assertEqual(self.b.book_trades("2H RSI SHORT"), [])
        self.n.alerts.flush(force=True)                 # 16 Dec 2026: a scan is written at flush
        al = list(csv.DictReader(open(os.path.join(self.b.cfg["data_dir"], "alerts.csv"))))
        self.assertEqual((al[-1]["strategy"], al[-1]["symbol"]), ("2H RSI SHORT", "AUSDT"))

    def test_open_trade_closed_once_at_start(self):
        N.RETIRED, saved = (), N.RETIRED
        try:
            self.rsi_entry("short")                       # a trade while the book was still running
        finally:
            N.RETIRED = saved
        self.assertEqual(len(self.b.book_trades("2H RSI SHORT")), 1)
        self.n.close_retired()
        self.assertEqual(self.b.book_trades("2H RSI SHORT"), [])
        with open(self.b.trades_file) as fh:
            rows = list(csv.DictReader(fh))
        self.assertIn("MANUAL CLOSE (retire)", rows[-1].get("exit_reason") or rows[-1].get("reason") or str(rows[-1]))

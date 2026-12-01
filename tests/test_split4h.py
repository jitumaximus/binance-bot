"""1 Dec 2026: 4H RETRACE LONG / SHORT in their own $100 books, up to 3 trades each. Margin per trade =
min(free margin, equity / 3) at entry (equity = cash + margin in open trades); "book full" = 3 trades open or free
margin < 25% of equity / 3 (the mid trading then cancels the setup: no late entry); a coin at most once per book;
simultaneous setups highest 24h volume first; no leftover rule."""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import retrace4h as X  # noqa: E402
from tests.test_retrace4h import BAR0, P4, candles  # noqa: E402
from tests import test_rsi1h as TR  # noqa: E402

LB, SB = "4H RETRACE LONG", "4H RETRACE SHORT"
BIG_LONG = (100.0, 103.1, 99.9, 103.0)          # mid 101.5


class Rules(unittest.TestCase):
    def test_slot_margin(self):
        self.assertAlmostEqual(X.slot_margin(100, 100, 3), 100 / 3)
        self.assertAlmostEqual(X.slot_margin(20, 100, 3), 20)          # less free than a third: what is free
        self.assertEqual(X.slot_margin(-1, 100, 3), 0.0)

    def test_book_full(self):
        self.assertIsNone(X.book_full(0, 100, 100, 3, 0.25))
        self.assertIsNone(X.book_full(2, 9, 100, 3, 0.25))             # 9 >= 25% of 33.33 (8.33)
        self.assertEqual(X.book_full(3, 50, 100, 3, 0.25)[1], "max open trades")
        self.assertEqual(X.book_full(1, 8, 100, 3, 0.25)[1], "no free margin")     # 8 < 8.33

    def test_config(self):
        c = X.load_cfg({})
        self.assertEqual((c["max_open"], c["leverage"], c["start_balance"], c["min_slot_share"], c["stop_pct"]),
                         (3, 15, 100, 0.25, 0.02))
        self.assertEqual(X.BOOKS, (LB, SB))


class Live(unittest.TestCase):
    ev = TR.Runner.ev
    COINS = {"AUSDT": (21, 9_000_000), "BUSDT": (22, 5_000_000), "CUSDT": (23, 7_000_000), "DUSDT": (24, 1_000_000)}

    def setUp(self):
        TR.Runner.setUp(self)
        self.x = self.b.retrace
        self.x.ensure_books()
        for sym, (pid, vol) in self.COINS.items():
            self.fd.add(sym, pid, vol, [])
        self.r.prods = self.r.universe()
        self.fd.depth_qty = 1e9
        self.fd.request = lambda m, path, params=None: (
            {"price": str(self.fd.px[params["symbol"]])} if params and params.get("symbol")
            else [{"symbol": s, "price": str(p)} for s, p in self.fd.px.items()])

    def scan(self, syms, big=BIG_LONG):
        c4 = candles(big=big)
        self.fd.c4 = {s: c4 for s in syms}
        orig = self.fd.candles
        self.fd.candles = lambda sym, res, count, now=None: (
            [x for x in self.fd.c4.get(sym, []) if now is None or x["time"] <= now] if res == "4h"
            else orig(sym, res, count, now))
        bar = c4[-1]["time"] + P4
        self.x.on_close(bar + 9, bar, self.x.fetch_all(list(syms), bar))
        return bar

    def poll(self, now):
        self.b._all_px = None
        self.x.poll(now)

    def test_three_trades_a_third_each_then_full(self):
        bar = self.scan(["AUSDT", "BUSDT", "CUSDT", "DUSDT"])
        self.assertEqual(len(self.x.st["armed"]), 4)
        for s in self.COINS:
            self.fd.px[s] = 101.5                                       # all four back at the mid together
        self.poll(bar + 60)
        ts = self.b.book_trades(LB)
        self.assertEqual([t["symbol"] for t in ts], ["AUSDT", "CUSDT", "BUSDT"])     # highest 24h volume first
        for t in ts:
            self.assertAlmostEqual(t["margin"], 100 / 3, delta=0.2)     # min(free, equity / 3)
            self.assertEqual((t["leverage"], t["book"], t["strategy_name"]), (15, LB, LB))
        self.assertAlmostEqual(ts[1]["extra"]["slot_margin"], 100 / 3, places=3)
        self.assertLess(ts[1]["extra"]["free_margin"], 67.0)            # the 2nd saw the 1st's margin in use
        cancel = [e for e in self.ev("4H_CANCEL") if e["symbol"] == "DUSDT"]
        self.assertEqual(cancel[-1]["reason"], X.FULL)                  # 3 open: the 4th is never entered later
        self.assertEqual(self.x.st["armed"], {})
        self.assertNotIn("leftover", self.b.book(LB))
        self.assertIn("margin $33.33 = min(free $100.00, equity $100.00 / 3)", next(
            m for m in self.sent if "ENTERED [4H RETRACE LONG]" in m and "AUSDT" in m))
        self.assertIn("4H RETRACE LONG: equity $100.00 | cash $", self.sent[-1])
        self.assertIn("3 of 3 trade(s) open", self.sent[-1])

    def test_free_margin_below_a_quarter_of_a_slot_is_full(self):
        bar = self.scan(["AUSDT"])
        self.b.book(LB)["open_trade"] = {"symbol": "XUSDT", "product_id": 99, "side": "long", "margin": 92.0}
        self.fd.px["AUSDT"] = 101.5
        self.poll(bar + 60)                                             # free $8 < 25% of $33.33
        self.assertEqual(len(self.b.book_trades(LB)), 1)
        self.assertEqual(self.ev("4H_CANCEL")[-1]["reason"], X.FULL)

    def test_second_trade_uses_what_is_free_when_less_than_a_third(self):
        bar = self.scan(["AUSDT"])
        self.b.book(LB)["open_trade"] = {"symbol": "XUSDT", "product_id": 99, "side": "long", "margin": 80.0}
        self.fd.px["AUSDT"] = 101.5
        self.poll(bar + 60)                                             # free $20 >= $8.33: enters with $20
        t = [t for t in self.b.book_trades(LB) if t["symbol"] == "AUSDT"][0]
        self.assertAlmostEqual(t["margin"], 20.0, delta=0.2)

    def test_coin_never_twice_in_the_same_book(self):
        bar = self.scan(["AUSDT"])
        self.b.book(LB)["open_trade"] = {"symbol": "AUSDT", "product_id": 21, "side": "long", "margin": 10.0}
        self.fd.px["AUSDT"] = 101.5
        self.poll(bar + 60)
        self.assertEqual(len(self.b.book_trades(LB)), 1)
        self.assertEqual(self.ev("4H_SKIP")[-1]["reason"], f"this coin is already held by {LB}")
        self.assertEqual(len(self.x.st["armed"]), 1)                    # skipped, not cancelled: retried later

    def test_other_book_holding_the_coin_does_not_block(self):
        bar = self.scan(["AUSDT"])
        self.b.book(SB)["open_trade"] = {"symbol": "AUSDT", "product_id": 21, "side": "short", "margin": 10.0}
        self.fd.px["AUSDT"] = 101.5
        self.poll(bar + 60)
        self.assertEqual([t["symbol"] for t in self.b.book_trades(LB)], ["AUSDT"])

    def test_status_shows_equity_cash_pnl_and_trades(self):
        bar = self.scan(["AUSDT", "BUSDT"])
        self.fd.px["AUSDT"] = self.fd.px["BUSDT"] = 101.5
        self.poll(bar + 60)
        self.b.book(SB)["balance"] = 104.5
        txt = self.b.status_text()
        self.assertIn("4H RETRACE LONG: equity $100.00 | cash $33.", txt)
        self.assertIn("P&L $+0.00 (start $100.00) | 2 of 3 trade(s) open", txt)
        self.assertIn("4H RETRACE SHORT: equity $104.50 | cash $104.50 | P&L $+4.50", txt)
        self.assertEqual(sum(1 for line in txt.splitlines() if "AUSDT" in line or "BUSDT" in line), 2)


if __name__ == "__main__":
    unittest.main()

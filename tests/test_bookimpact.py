"""16 Dec 2026: the ORDER-BOOK IMPACT CHECK (bookimpact.py) and its use at every paper fill of FUNDING FLUSH and
4H BREADTH BREAKOUT: the walk (bids for a sell, asks for a buy), share of the book, 10x, exceeds_book, the worse-of
rule (stops: max(stop, book) for a buy), the logs, the Telegram line and the day stats. No network."""
import csv
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import bookimpact as BI  # noqa: E402
import breadth4h as B  # noqa: E402
import funding_flush as F  # noqa: E402
from tests import test_breadth4h as TB  # noqa: E402
from tests import test_funding_flush as TF  # noqa: E402

BOOK = {"bids": [["100", "5"], ["99", "5"], ["98", "10"]], "asks": [["101", "5"], ["102", "5"], ["103", "10"]]}


class Helper(unittest.TestCase):
    def test_sell_walks_bids_buy_walks_asks(self):
        s = BI.impact_from_depth(BOOK, "sell", 400)          # all at 100
        self.assertEqual((s["best"], s["avg"], s["book_slip_pct"]), (100.0, 100.0, 0.0))
        z = BI.impact_from_depth({"bids": [["0.1", "1000000"]]}, "sell", 3.3)   # float noise -> 0.0, never -0.0
        self.assertEqual(str(z["book_slip_pct"]), "0.0")
        b = BI.impact_from_depth(BOOK, "buy", 1010)          # 505 at 101, 505 at 102
        self.assertEqual(b["best"], 101.0)
        self.assertAlmostEqual(b["avg"], 1010 / (505 / 101 + 505 / 102))
        self.assertGreater(b["book_slip_pct"], 0)
        s2 = BI.impact_from_depth(BOOK, "sell", 990)          # 500 at 100, 490 at 99
        self.assertLess(s2["avg"], 100)
        self.assertGreater(s2["book_slip_pct"], 0)           # slippage is positive for both sides

    def test_share_10x_and_exceeds(self):
        total_bids = 500 + 495 + 980
        s = BI.impact_from_depth(BOOK, "sell", 197.5)
        self.assertAlmostEqual(s["book_share_pct"], round(197.5 / total_bids * 100, 2))
        self.assertGreaterEqual(s["slip_10x_pct"], s["book_slip_pct"])
        self.assertFalse(s["exceeds_book"])
        big = BI.impact_from_depth(BOOK, "sell", 5000)
        self.assertTrue(big["exceeds_book"])
        self.assertEqual(big["book_share_pct"], 100.0)

    def test_choose_worse_and_stops(self):
        imp = BI.impact_from_depth(BOOK, "buy", 1010)        # avg ~101.5
        f, x = BI.choose("buy", 101.04, imp)
        self.assertEqual((f, x["slip_used"]), (imp["avg"], "book"))
        f, x = BI.choose("buy", 105.0, imp)
        self.assertEqual((f, x["slip_used"]), (105.0, "assumed"))
        f, x = BI.choose("buy", 101.0, imp, stop=104.0)      # stop above the book: max(stop, book) = 104
        self.assertEqual((f, x["slip_used"]), (104.0, "book"))
        s = BI.impact_from_depth(BOOK, "sell", 400)
        f, x = BI.choose("sell", 99.96, s)                    # assumed is worse than the book's 100
        self.assertEqual((f, x["slip_used"]), (99.96, "assumed"))
        f, x = BI.choose("sell", 99.96, None)
        self.assertEqual((f, x["slip_used"]), (99.96, "assumed (no book)"))

    def test_line_and_day_stats(self):
        st = {}
        x = {"book_slip_pct": 0.05, "book_share_pct": 1.2, "slip_10x_pct": 0.4, "exceeds_book": False, "slip_used": "book"}
        self.assertEqual(BI.line(x), "book impact: slip 0.050%, 1.2% of book, 10x: 0.400% | fill: book")
        ts = 1_797_408_000
        BI.record(st, "X", x, ts)
        BI.record(st, "X", dict(x, book_slip_pct=0.15), ts)
        day = "2026-12-16"
        self.assertEqual(BI.day_line(st, "X", day), "X: book slippage avg 0.100%, worst 0.150% (2 fills)")
        self.assertEqual(BI.day_line(st, "Y", day), "Y: book slippage - no fills")
        self.assertIsNone(BI.summary_due(st, "X", ts))                 # first call: remembers today
        self.assertIsNone(BI.summary_due(st, "X", ts + 3600))
        self.assertEqual(BI.summary_due(st, "X", ts + 86400), day)     # the next New York day: report the last
        self.assertIsNone(BI.summary_due(st, "X", ts + 86400 + 60))


class DepthData:
    """wraps a test's fake data: answers /fapi/v1/depth from a thin book around the price"""
    def __init__(self, inner, book):
        self.inner, self.book, self.calls = inner, book, []

    def request(self, method, path, params=None):
        if path == "/fapi/v1/depth":
            self.calls.append(params)
            return self.book(params["symbol"])
        return self.inner.request(method, path, params)


def thin(px, step=0.002, qty_usd=300):
    lv = lambda sgn: [[str(px * (1 + sgn * step * i)), str(qty_usd / px)] for i in range(50)]  # noqa: E731
    return {"bids": lv(-1), "asks": lv(1)}


class Flush(unittest.TestCase):
    def test_entry_and_exit_use_the_book(self):
        b, f = TF.make()
        TF.Flow.setup_signal(TF.Flow(), b, f)
        b.data = DepthData(b.data, lambda s: thin(1.0))
        f.tick(TF.T / 1000 + 310)
        p = f.st["pos"][0]
        self.assertLess(p["entry"], 1.0 * (1 - 0.0004))      # $1,250 into a thin book is worse than 0.04%
        self.assertEqual(p["imp_in"]["slip_used"], "book")
        self.assertAlmostEqual(p["notional"], 1250.0)
        self.assertEqual(b.data.calls[0], {"symbol": "AAAUSDT", "limit": 50})
        self.assertIn("book impact: slip", b.sent[-1])
        b.px = {"AAAUSDT": 0.9}
        b.data.book = lambda s: thin(0.9)
        f.tick(TF.T / 1000 + 3605)
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            r = list(csv.DictReader(fh))[0]
        self.assertEqual((r["entry_slip_used"], r["exit_slip_used"]), ("book", "book"))
        self.assertGreater(float(r["exit_book_slip_pct"]), 0.04)
        self.assertGreater(float(r["exit_price"]), 0.9 * 1.0004)
        with open(b.trades_file) as fh:
            t = list(csv.DictReader(fh))[0]
        self.assertIn("book impact entry: slip", t["setup"])
        self.assertIn("book impact: slip", b.sent[-1])
        self.assertEqual(b.state["book_impact"][F.BOOK][max(b.state["book_impact"][F.BOOK])]["n"], 2)

    def test_old_header_is_rewritten(self):
        b, f = TF.make()
        path = os.path.join(f.dir, "trades.csv")
        old = F.TRADE_COLS[:F.TRADE_COLS.index("balance_after") + 1]
        with open(path, "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=old)
            w.writeheader()
            w.writerow({k: "1" for k in old})
        f.append({k: "2" for k in F.TRADE_COLS})
        with open(path) as fh:
            rows = list(csv.DictReader(fh))
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["exit_slip_used"], "")
        self.assertEqual(rows[1]["exit_slip_used"], "2")

    def test_stop_fill_max_of_stop_and_book(self):
        b, f = TF.make()
        TF.Flow.setup_signal(TF.Flow(), b, f)
        f.tick(TF.T / 1000 + 310)                             # no depth answer: assumed
        p = f.st["pos"][0]
        self.assertEqual(p["imp_in"]["slip_used"], "assumed (no book)")
        b.data = DepthData(b.data, lambda s: thin(p["stop"] * 1.001))    # the book is above the stop
        b.px = {"AAAUSDT": p["stop"] * 1.0001}
        f.tick(TF.T / 1000 + 400)
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            r = list(csv.DictReader(fh))[0]
        self.assertEqual(r["exit_reason"], "STOP")
        self.assertGreater(float(r["exit_price"]), p["stop"] * 1.001)
        self.assertEqual(r["exit_slip_used"], "book")


class Breadth(unittest.TestCase):
    def test_entry_half_and_exit_logged(self):
        b, x, syms = TB.make(n_coins=8, longs=2)
        b.data = DepthData(b.data, lambda s: thin(105.5, step=0.001, qty_usd=100))       # thin: ~$385 walks 4 levels
        x.check(TB.CLOSE + 15, TB.CLOSE)
        p = x.st["pos"][0]
        self.assertEqual(p["imp_in"]["slip_used"], "book")
        self.assertGreater(p["entry"], 105.5 * 1.0005)
        self.assertAlmostEqual(p["entry"] - p["stop"], p["D"])          # the stop follows the real fill
        b.px[p["symbol"]] = p["half_at"] + 0.01
        b.data.book = lambda s: thin(p["half_at"], step=0.0005, qty_usd=2000)
        x.check_prices(TB.CLOSE + 100)
        self.assertTrue(p["half"])
        self.assertIsNotNone(p["imp_half"])
        b.px[p["symbol"]] = p["stop"] - 0.5
        b.data.book = lambda s: thin(p["stop"] - 0.5)
        x.check_prices(TB.CLOSE + 160)
        with open(os.path.join(x.dir, "fills.csv")) as fh:
            rows = [r for r in csv.DictReader(fh) if r["symbol"] == p["symbol"]]
        self.assertEqual([r["fill"] for r in rows], ["entry", "half", "exit"])
        self.assertTrue(all(r["slip_used"] in ("book", "assumed") for r in rows))
        with open(b.trades_file) as fh:
            t = [r for r in csv.DictReader(fh) if r["symbol"] == p["symbol"]][0]
        self.assertIn("book impact entry: slip", t["setup"])
        self.assertIn("; half: slip", t["setup"])
        self.assertTrue(any("HALF EXIT" in m and "book impact" in m for m in b.sent))

    def test_no_book_keeps_the_assumed_fill(self):
        b, x, syms = TB.make(n_coins=8, longs=2)             # the fake data has no depth endpoint
        x.check(TB.CLOSE + 15, TB.CLOSE)
        p = x.st["pos"][0]
        self.assertAlmostEqual(p["entry"], 105.5 * 1.0005)
        self.assertEqual(p["imp_in"]["slip_used"], "assumed (no book)")


if __name__ == "__main__":
    unittest.main()

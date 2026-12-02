"""2 Dec 2026: 4H RETRACE LONG / SHORT back to maximum-size entries, stablecoins / pegged tokens excluded.
Each entry uses ALL free margin: size = min(free x 15, the 0.05% price-impact limit). A 2nd / 3rd trade only from the
leftover of an entry cut by the impact limit (>= MIN_TRADE_MARGIN_PCT 25% of the book, max 3 open); "book full" = no
margin left above that minimum, or 3 open (the mid trading then cancels the setup: no late entry). A coin at most once
per book. Never armed: base assets in EXCLUDE_PEGGED or starting / ending with USD, and setups whose previous 24 4h
candles average a body below MIN_AVG_BODY_PCT (0.3%) of the price (4H_SKIP "pegged / too quiet")."""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import retrace4h as X  # noqa: E402
from tests.test_retrace4h import BAR0, P4, candles  # noqa: E402
from tests import test_rsi1h as TR  # noqa: E402

LB, SB = "4H RETRACE LONG", "4H RETRACE SHORT"
BIG_LONG = (100.0, 103.1, 99.9, 103.0)          # mid 101.5


def quiet_candles(n=30, t0=BAR0):
    """Bodies of 0.1 at ~100 (0.1% of the price), then a 'big' green one (0.3, 94% of its range)."""
    out = [{"time": t0 + i * P4, "open": 100.0 if i % 2 == 0 else 100.1, "high": 100.15, "low": 99.95,
            "close": 100.1 if i % 2 == 0 else 100.0, "volume": 1} for i in range(n)]
    out.append({"time": t0 + n * P4, "open": 100.0, "high": 100.31, "low": 99.99, "close": 100.3, "volume": 1})
    return out


class Rules(unittest.TestCase):
    def test_pegged_by_name(self):
        names = X.load_cfg({})["exclude_pegged"]
        for s in ("USDCUSDT", "FDUSDUSDT", "PAXGUSDT", "XAUTUSDT", "EURUSDT", "USD1USDT", "RLUSDUSDT", "BFUSDUSDT",
                  "USDEUSDT", "DAIUSDT", "USDXUSDT", "ABCUSDUSDT"):
            self.assertTrue(X.is_pegged(s, names), s)
        for s in ("BTCUSDT", "SUSHIUSDT", "USUALUSDT", "SUSDT", "DAIKONUSDT"):
            self.assertFalse(X.is_pegged(s, names), s)

    def test_pegged_list_from_config(self):
        c = X.load_cfg({"EXCLUDE_PEGGED": "foo, BAR"})
        self.assertEqual(c["exclude_pegged"], {"FOO", "BAR"})
        self.assertTrue(X.is_pegged("BARUSDT", c["exclude_pegged"]))
        self.assertFalse(X.is_pegged("PAXGUSDT", c["exclude_pegged"]))
        self.assertTrue(X.is_pegged("USDCUSDT", c["exclude_pegged"]))     # the USD prefix / suffix rule stays

    def test_too_quiet(self):
        self.assertTrue(X.too_quiet(0.29, 100, 0.003))
        self.assertFalse(X.too_quiet(0.30, 100, 0.003))

    def test_config(self):
        c = X.load_cfg({})
        self.assertEqual((c["max_open"], c["leverage"], c["start_balance"], c["min_trade_margin"], c["stop_pct"],
                          c["min_avg_body_pct"]), (3, 15, 100, 0.25, 0.02, 0.003))
        self.assertNotIn("min_slot_share", c)
        self.assertEqual(X.BOOKS, (LB, SB))


class Live(unittest.TestCase):
    ev = TR.Runner.ev
    COINS = {"AUSDT": (21, 9_000_000), "BUSDT": (22, 5_000_000), "CUSDT": (23, 7_000_000), "DUSDT": (24, 1_000_000),
             "USDCUSDT": (25, 8_000_000), "PAXGUSDT": (26, 6_000_000)}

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

    def scan(self, syms, big=BIG_LONG, c4=None):
        c4 = c4 or candles(big=big)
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

    def test_first_entry_uses_all_free_margin_then_no_leftover_means_full(self):
        bar = self.scan(["AUSDT", "BUSDT", "CUSDT"])
        for s in ("AUSDT", "BUSDT", "CUSDT"):
            self.fd.px[s] = 101.5
        self.poll(bar + 60)
        ts = self.b.book_trades(LB)
        self.assertEqual([t["symbol"] for t in ts], ["AUSDT"])               # highest volume, the whole book
        self.assertAlmostEqual(ts[0]["margin"], 100.0, delta=0.2)
        self.assertEqual(ts[0]["leverage"], 15)
        self.assertNotIn("leftover", self.b.book(LB))                        # not impact-capped: no leftover
        cancel = {e["symbol"]: e["reason"] for e in self.ev("4H_CANCEL")}
        self.assertEqual((cancel.get("CUSDT"), cancel.get("BUSDT")), (X.FULL, X.FULL))
        self.assertEqual(self.x.st["armed"], {})
        msg = next(m for m in self.sent if "ENTERED [4H RETRACE LONG]" in m and "AUSDT" in m)
        self.assertIn("Sizing: target 14.7", msg)
        self.assertIn("(free margin $100.00 x 15)", msg)
        self.assertIn("size: target 14.7", ts[0]["extra"]["detail"])
        self.assertIn("(free $100.00 x 15), impact limit", ts[0]["extra"]["detail"])

    def test_impact_capped_entries_trade_the_leftover(self):
        self.fd.depth_qty = 1.2                      # 6 coins inside 0.05%: ~$609 notional = ~$40.6 margin at 15x
        bar = self.scan(["AUSDT", "BUSDT", "CUSDT"])
        for s in ("AUSDT", "BUSDT", "CUSDT"):
            self.fd.px[s] = 101.5
        self.poll(bar + 60)
        ts = self.b.book_trades(LB)
        self.assertEqual([t["symbol"] for t in ts], ["AUSDT", "CUSDT"])
        self.assertAlmostEqual(ts[0]["margin"], 40.6, delta=0.3)
        self.assertAlmostEqual(ts[1]["margin"], 40.6, delta=0.3)            # from the ~$59.4 leftover
        self.assertAlmostEqual(ts[1]["extra"]["free_margin"], 100 - ts[0]["margin"], delta=0.05)
        left = self.b.book(LB)["leftover"]["margin"]                         # ~$18.8 < 25% of $100: too small
        self.assertLess(left, 25)
        self.assertEqual({e["symbol"]: e["reason"] for e in self.ev("4H_CANCEL")}.get("BUSDT"), X.FULL)

    def test_open_trade_without_leftover_blocks_a_new_one(self):
        bar = self.scan(["AUSDT"])
        self.b.book(LB)["open_trade"] = {"symbol": "XUSDT", "product_id": 99, "side": "long", "margin": 30.0}
        self.fd.px["AUSDT"] = 101.5
        self.poll(bar + 60)                                                  # $70 free but no leftover
        self.assertEqual(len(self.b.book_trades(LB)), 1)
        self.assertEqual(self.ev("4H_CANCEL")[-1]["reason"], X.FULL)

    def test_coin_never_twice_in_the_same_book(self):
        bar = self.scan(["AUSDT"])
        bk = self.b.book(LB)
        bk["open_trade"] = {"symbol": "AUSDT", "product_id": 21, "side": "long", "margin": 10.0}
        bk["leftover"] = {"margin": 90.0, "after": "AUSDT", "ts": bar}
        self.fd.px["AUSDT"] = 101.5
        self.poll(bar + 60)
        self.assertEqual(len(self.b.book_trades(LB)), 1)
        self.assertEqual(self.ev("4H_SKIP")[-1]["reason"], f"this coin is already held by {LB}")
        self.assertEqual(len(self.x.st["armed"]), 1)                         # skipped, not cancelled: retried later

    def test_other_book_holding_the_coin_does_not_block(self):
        bar = self.scan(["AUSDT"])
        self.b.book(SB)["open_trade"] = {"symbol": "AUSDT", "product_id": 21, "side": "short", "margin": 10.0}
        self.fd.px["AUSDT"] = 101.5
        self.poll(bar + 60)
        self.assertEqual([t["symbol"] for t in self.b.book_trades(LB)], ["AUSDT"])

    def test_stablecoins_never_scanned_and_listed_once(self):
        prods = self.x.prods()
        self.assertNotIn("USDCUSDT", prods)
        self.assertNotIn("PAXGUSDT", prods)
        self.assertIn("AUSDT", prods)
        self.x.prods()
        ex = self.ev("4H_EXCLUDED")
        self.assertEqual(len(ex), 1)                                         # once per day
        self.assertEqual(ex[0]["symbols"], ["PAXGUSDT", "USDCUSDT"])

    def test_excluded_listed_at_startup(self):
        self.b.startup()
        self.assertEqual(self.ev("4H_EXCLUDED")[-1]["symbols"], ["PAXGUSDT", "USDCUSDT"])
        self.assertTrue(any("4H RETRACE excluded as stablecoin / pegged: PAXGUSDT, USDCUSDT" in m for m in self.sent))

    def test_quiet_setup_is_skipped_not_armed(self):
        bar = self.scan(["AUSDT"], c4=quiet_candles())
        self.assertEqual(self.x.st["armed"], {})
        sk = self.ev("4H_SKIP")[-1]
        self.assertEqual(sk["symbol"], "AUSDT")
        self.assertTrue(sk["reason"].startswith("pegged / too quiet: average 4h body 0.1"), sk["reason"])
        self.fd.px["AUSDT"] = 100.15
        self.poll(bar + 60)
        self.assertEqual(self.b.book_trades(LB), [])

    def test_lively_setup_still_arms(self):
        self.scan(["AUSDT"])
        self.assertEqual(len(self.x.st["armed"]), 1)

    def test_status_shows_equity_cash_pnl_and_trades(self):
        bar = self.scan(["AUSDT"])
        self.fd.px["AUSDT"] = 101.5
        self.poll(bar + 60)
        self.b.book(SB)["balance"] = 104.5
        txt = self.b.status_text()
        self.assertIn("4H RETRACE LONG: equity $100.00 | cash $0.", txt)
        self.assertIn("P&L $+0.00 (start $100.00) | 1 of 3 trade(s) open", txt)
        self.assertIn("4H RETRACE SHORT: equity $104.50 | cash $104.50 | P&L $+4.50", txt)


if __name__ == "__main__":
    unittest.main()

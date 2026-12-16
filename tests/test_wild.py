"""11 Dec 2026: WILD SHORT NEUTRAL (wild.py). Target maths, the $5 / 10% skip rule, universe and volatility, paper
execution (maker fill on a trade-through, 30 s repricing, taker walk after 10 min, chunks), funding, the drawdown
alert / close-all, delisting, and the skipped day. No network: fake Binance data."""
import csv
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import wild as W  # noqa: E402

DAY = 86_400_000
NOW = 1_797_000_060.0                      # a time 1 minute into a UTC day
NOW_MS = int(NOW * 1000)
TODAY0 = NOW_MS - NOW_MS % DAY


def kl(day0_ms, close, qvol):
    return [day0_ms, close, close, close, close, 1.0, day0_ms + DAY - 1, qvol]


def series(closes, qvols, open_day=True):
    """daily klines ending with today's (open, not closed) candle when open_day"""
    n = len(closes)
    out = [kl(TODAY0 - (n - i) * DAY, closes[i], qvols[i]) for i in range(n)]
    if open_day:
        out.append(kl(TODAY0, closes[-1], 0.0))
    return out


class FakeData:
    def __init__(self):
        self.info, self.klines, self.marks, self.bt, self.books, self.funding = [], {}, {}, {}, {}, []
        self.rates, self.intervals = {}, {}          # current funding rate / interval (h) when not 8
        self.calls = []

    def request(self, method, path, params=None):
        self.calls.append(path)
        if path == "/fapi/v1/exchangeInfo":
            return {"symbols": self.info}
        if path == "/fapi/v1/klines":
            return self.klines.get(params["symbol"], [])
        if path == "/fapi/v1/premiumIndex":
            return [{"symbol": s, "markPrice": str(p), "lastFundingRate": str(self.rates.get(s, 0.0001))}
                    for s, p in self.marks.items()]
        if path == "/fapi/v1/fundingInfo":
            return [{"symbol": s, "fundingIntervalHours": h} for s, h in self.intervals.items()]
        if path == "/fapi/v1/ticker/bookTicker":
            return [{"symbol": s, "bidPrice": str(b), "askPrice": str(a)} for s, (b, a) in self.bt.items()]
        if path == "/fapi/v1/fundingRate":
            return [x for x in self.funding if int(x["fundingTime"]) >= params["startTime"]][:params["limit"]]
        raise AssertionError(path)

    def orderbook(self, sym, limit=20):
        return self.books.get(sym, ([], []))


def sym_info(sym, status="TRADING", delivery=4133404800000, base=None, utype="COIN", sub=("Crypto",)):
    return {"symbol": sym, "contractType": "PERPETUAL", "quoteAsset": "USDT", "status": status,
            "baseAsset": base or sym[:-4], "deliveryDate": delivery, "underlyingType": utype,
            "underlyingSubType": list(sub),
            "filters": [{"filterType": "LOT_SIZE", "stepSize": "0.001"}, {"filterType": "PRICE_FILTER", "tickSize": "0.01"}]}


class FakeBot:
    def __init__(self):
        import bot
        self.cfg = {"data_dir": tempfile.mkdtemp()}
        self.state = {"books": {}}
        self.data = FakeData()
        self.sent, self.events, self.last = [], [], {}
        self.new_book = bot.Bot.new_book
        self.tg = type("T", (), {"send": lambda _s, m: self.sent.append(m)})()

    def event(self, typ, **kw):
        self.events.append((typ, kw))

    def save_state(self):
        pass

    def all_prices(self, max_age=2.0):
        return self.last


def make(cfg=None):
    b = FakeBot()
    w = W.Wild(b, cfg or W.load_cfg({"WILD_RETIRED": "0"}))   # the running-book tests (retired: Retire below)
    w.ensure_books()
    return b, w


class TargetMaths(unittest.TestCase):
    def test_after_netting_long_short_2_25x_each_gross_4_5x_wild_net_minus_7_5pct(self):
        uni = [f"C{i}USDT" for i in range(150)]
        wild = uni[:30]
        self.assertAlmostEqual(W.leg_x(150, 30, 4.5), 2.8125)
        t = W.targets(1000.0, uni, wild, 4.5)
        self.assertEqual(len(t), 150)
        for s in wild:
            self.assertAlmostEqual(t[s], -75.0)                       # +1.875% - 9.375% = -7.5% of E
        for s in uni[30:]:
            self.assertAlmostEqual(t[s], 18.75)                       # +1.875% of E
        longs = sum(v for v in t.values() if v > 0)
        shorts = -sum(v for v in t.values() if v < 0)
        self.assertAlmostEqual(longs, 2250.0)                         # 2.25 x E after netting
        self.assertAlmostEqual(shorts, 2250.0)
        self.assertAlmostEqual(longs + shorts, 4500.0)                # gross 4.5 x E
        self.assertAlmostEqual(sum(t.values()), 0.0)

    def test_targets_scale_with_equity(self):
        t = W.targets(2345.0, ["A", "B", "C", "D", "E"], ["A"], 4.5)
        L = 2.25 / (1 - 1 / 5)
        self.assertAlmostEqual(t["A"], 2345 * (L / 5 - L))
        self.assertAlmostEqual(sum(v for v in t.values() if v > 0), 2.25 * 2345)
        self.assertAlmostEqual(sum(t.values()), 0.0)


class SkipRule(unittest.TestCase):
    def test_below_5_dollars_or_10pct_skipped_coins_that_left_always_closed(self):
        tgt = {"A": 100.0, "B": 100.0, "C": 100.0, "D": 20.0, "F": -60.0}
        cur = {"A": 0.96,              # $96 -> $100: $4 change, skipped (< $5)
               "B": 0.91,              # $91 -> $100: $9 but 9% of target, skipped (< 10%)
               "C": 0.89,              # $89 -> $100: $11, 11%: resized
               "E": 0.01,              # left the list: closed even at $1
               "F": 0.20}              # long $20 -> short $60: flip
        prices = {k: 100.0 for k in "ABCDEF"}
        out = {s: (round(q, 6), why) for s, q, why in W.plan_orders(tgt, cur, prices, 5, 0.10)}
        self.assertEqual(out["A"], (0.0, "skip"))
        self.assertEqual(out["B"], (0.0, "skip"))
        self.assertEqual(out["C"], (0.11, "resize"))
        self.assertEqual(out["D"], (0.2, "open"))
        self.assertEqual(out["E"], (-0.01, "close"))
        self.assertEqual(out["F"], (-0.8, "flip"))

    def test_small_new_coin_below_5_dollars_skipped(self):
        out = W.plan_orders({"A": 4.0}, {}, {"A": 2.0}, 5, 0.10)
        self.assertEqual(out, [("A", 0.0, "skip")])


class Universe(unittest.TestCase):
    def test_stables_and_btcdom(self):
        for s in ("USDCUSDT", "FDUSDUSDT", "TUSDUSDT", "USDPUSDT", "DAIUSDT", "USDEUSDT", "USDSUSDT", "PYUSDUSDT",
                  "USD1USDT"):
            self.assertTrue(W.is_stable(s), s)
        self.assertFalse(W.is_stable("BTCUSDT"))
        self.assertIn("BTCDOMUSDT", W.EXCLUDE)
        self.assertTrue(W.looks_pegged([1.0, 1.001, 0.999] * 5))
        self.assertFalse(W.looks_pegged([1.0, 1.05, 0.999] * 5))

    def test_vol_is_sample_std_of_14_returns_latest_day_included(self):
        closes = [100.0]
        for r in [0.01, -0.02, 0.03, 0.0, 0.05, -0.01, 0.02, -0.03, 0.01, 0.04, -0.02, 0.0, 0.01, -0.05]:
            closes.append(closes[-1] * (1 + r))
        import statistics
        want = statistics.stdev([0.01, -0.02, 0.03, 0.0, 0.05, -0.01, 0.02, -0.03, 0.01, 0.04, -0.02, 0.0, 0.01, -0.05])
        self.assertAlmostEqual(W.vol_of([50.0] + closes, 14), want)          # older closes ignored
        self.assertIsNone(W.vol_of(closes[:-1], 14))

    def test_volume_rank_uses_the_7_days_before_the_latest_closed_day(self):
        days = {"BIGTODAY": series([10 + 0.1 * (i % 3) for i in range(20)], [1.0] * 19 + [1e12], open_day=False),
                "STEADY": series([10 + 0.1 * (i % 2) for i in range(20)], [1000.0] * 20, open_day=False),
                "YOUNG": series([10 + 0.1 * (i % 2) for i in range(14)], [1e9] * 14, open_day=False)}
        r = W.rank_universe(days, 150, 15, 7, 14)
        self.assertEqual([x[0] for x in r], ["STEADY", "BIGTODAY"])          # YOUNG: 14 closed days < 15
        self.assertAlmostEqual(r[1][1], 1.0)                                  # the latest day's 1e12 not counted

    def test_closed_days_drop_todays_open_candle(self):
        k = series([1.0] * 16, [1.0] * 16)
        self.assertEqual(len(W.closed_days(k, NOW_MS)), 16)


class FundingFilter(unittest.TestCase):
    def test_hourly_and_4h_rates_converted_to_8h(self):
        self.assertAlmostEqual(W.funding_8h(-0.0028, 1), -0.0224)        # IOTX-like: -0.28% an hour = -2.24% / 8h
        self.assertAlmostEqual(W.funding_8h(0.0004, 4), 0.0008)
        self.assertAlmostEqual(W.funding_8h(0.0001, 8), 0.0001)
        self.assertAlmostEqual(W.funding_8h(0.0001, None), 0.0001)        # no interval listed: 8 h

    def test_abnormal_both_signs_above_0_10pct_of_8h(self):
        rates = {"POS": 0.0012, "NEG": -0.0012, "OK": 0.0009, "OKNEG": -0.001, "HOURLY": -0.0002, "HOURLYOK": 0.0001}
        x = W.abnormal_funding(rates, {"HOURLY": 1, "HOURLYOK": 1}, 0.001)
        self.assertEqual(sorted(x), ["HOURLY", "NEG", "POS"])            # exactly 0.10% is not above the limit
        self.assertAlmostEqual(x["HOURLY"], -0.0016)

    def test_gold_commodity_stock_index_excluded(self):
        self.assertTrue(W.is_commodity("PAXGUSDT", "PAXG", "COIN", ["RWA", "Crypto"]))
        self.assertTrue(W.is_commodity("XAUTUSDT", "XAUT", "COIN", ["RWA", "Crypto"]))
        self.assertTrue(W.is_commodity("COPPERUSDT", "COPPER", "COMMODITY", ["TradFi"]))
        self.assertTrue(W.is_commodity("TSLAUSDT", "TSLA", "EQUITY", ["TradFi"]))
        self.assertTrue(W.is_commodity("ALLUSDT", "ALL", "INDEX", ["Index", "Crypto"]))
        self.assertFalse(W.is_commodity("MANTRAUSDT", "MANTRA", "COIN", ["RWA", "Crypto"]))   # an RWA crypto project
        self.assertFalse(W.is_commodity("BTCUSDT", "BTC", "COIN", ["PoW", "Crypto"]))


class Execution(unittest.TestCase):
    def setUp(self):
        self.b, self.w = make()
        self.fd = self.b.data
        self.fd.bt = {"AAAUSDT": (99.0, 101.0)}
        self.fd.marks = {"AAAUSDT": 100.0}

    def rows(self, name):
        with open(os.path.join(self.w.dir, name)) as fh:
            return list(csv.DictReader(fh))

    def test_post_only_at_best_bid_filled_when_traded_through(self):
        w, t0 = self.w, 1000.0
        w.st["orders"] = [w.new_order("AAAUSDT", 10.0, "open", 1, t0)]
        self.b.last = {"AAAUSDT": 99.0}                     # at our price: not through, no fill
        w.work_orders(t0)
        o = w.st["orders"][0]
        self.assertEqual((o["price"], o["filled"]), (99.0, 0.0))
        self.b.last = {"AAAUSDT": 98.99}                    # traded through
        w.work_orders(t0 + 5)
        self.assertEqual(w.st["orders"], [])
        self.assertEqual(w.st["pos"]["AAAUSDT"]["qty"], 10.0)
        self.assertEqual(w.st["pos"]["AAAUSDT"]["avg"], 99.0)
        fee = 10 * 99 * 0.0002 * 1.18
        self.assertAlmostEqual(w.book()["balance"], 1000 - fee)
        r = self.rows("orders.csv")[0]
        self.assertEqual((r["side"], r["maker_share"], r["slippage_pct"]), ("BUY", "1.000", "0.0000"))
        self.assertAlmostEqual(float(r["fees"]), fee, places=6)

    def test_reprice_every_30s_then_taker_walk_after_10_min(self):
        w, t0 = self.w, 1000.0
        w.st["pos"]["AAAUSDT"] = {"qty": 5.0, "avg": 100.0, "since": 0}
        w.st["orders"] = [w.new_order("AAAUSDT", -5.0, "close", 1, t0)]
        self.b.last = {"AAAUSDT": 100.0}
        w.work_orders(t0)
        self.assertEqual(w.st["orders"][0]["price"], 101.0)          # sell at the best ask
        self.fd.bt = {"AAAUSDT": (98.0, 99.0)}
        self.b.last = {"AAAUSDT": 98.5}                    # below the new ask: a sell at 99 is not filled
        w.work_orders(t0 + 10)
        self.assertEqual(w.st["orders"][0]["price"], 101.0)          # not yet 30 s
        w.work_orders(t0 + 31)
        self.assertEqual(w.st["orders"][0]["price"], 99.0)           # repriced to the new best ask
        self.fd.books = {"AAAUSDT": ([(98.0, 2.0), (97.0, 10.0)], [(99.0, 5.0)])}
        w.work_orders(t0 + 601)                                       # 10 min: walk the bids
        self.assertEqual(w.st["orders"], [])
        self.assertNotIn("AAAUSDT", w.st["pos"])
        avg = (2 * 98 + 3 * 97) / 5
        fee = 5 * avg * 0.0005 * 1.18
        self.assertAlmostEqual(w.book()["balance"], 1000 + 5 * (avg - 100) - fee)
        r = self.rows("orders.csv")[0]
        self.assertEqual((r["side"], r["maker_share"]), ("SELL", "0.000"))
        self.assertAlmostEqual(float(r["avg_fill"]), avg)
        self.assertAlmostEqual(float(r["slippage_pct"]), (1 - avg / 101.0) * 100, places=4)   # vs the first ask

    def test_big_order_released_in_chunks(self):
        self.assertEqual(W.n_chunks(100, 200, 0.10), 5)               # 10% of 200 = 20 per chunk
        self.assertEqual(W.n_chunks(10, 200, 0.10), 1)
        self.assertEqual(W.depth_near([(99.9, 5), (99.0, 100)], [(100.1, 7), (101.0, 100)], 0.002), (5, 7))
        w, t0 = self.w, 1000.0
        w.st["orders"] = [w.new_order("AAAUSDT", 100.0, "open", 4, t0)]
        self.b.last = {"AAAUSDT": 98.0}
        w.work_orders(t0)                                             # chunk 1 of 4 (first 150 s)
        self.assertAlmostEqual(w.st["orders"][0]["filled"], 25.0)
        w.work_orders(t0 + 60)
        self.assertAlmostEqual(w.st["orders"][0]["filled"], 25.0)
        w.work_orders(t0 + 151)                                       # chunk 2 released
        self.assertAlmostEqual(w.st["orders"][0]["filled"], 50.0)

    def test_realised_pnl_on_reduce_and_flip(self):
        p = {"qty": 0.0, "avg": 0.0}
        self.assertEqual(W.apply_fill(p, -2.0, 50.0), 0.0)
        self.assertEqual(W.apply_fill(p, 1.0, 40.0), 10.0)            # short 1 closed 10 lower
        self.assertEqual((p["qty"], p["avg"]), (-1.0, 50.0))
        self.assertEqual(W.apply_fill(p, 3.0, 45.0), 5.0)             # flips to long 2 at 45
        self.assertEqual((p["qty"], p["avg"]), (2.0, 45.0))


class Funding(unittest.TestCase):
    def test_shorts_receive_positive_rate_longs_receive_negative_once(self):
        b, w = make()
        ft = 1_797_000_000_000
        w.st["pos"] = {"SSSUSDT": {"qty": -10.0, "avg": 100.0, "since": ft / 1000 - 100},
                       "LLLUSDT": {"qty": 5.0, "avg": 100.0, "since": ft / 1000 - 100},
                       "NEWUSDT": {"qty": 5.0, "avg": 100.0, "since": ft / 1000 + 100}}   # opened after: nothing
        w.st["funding_ts"] = ft - 1000
        b.data.funding = [{"symbol": "SSSUSDT", "fundingTime": ft, "fundingRate": "0.0001", "markPrice": "100"},
                          {"symbol": "LLLUSDT", "fundingTime": ft, "fundingRate": "-0.0002", "markPrice": "100"},
                          {"symbol": "NEWUSDT", "fundingTime": ft, "fundingRate": "0.01", "markPrice": "100"}]
        w.apply_funding()
        self.assertAlmostEqual(w.book()["balance"], 1000 + 0.1 + 0.1)
        self.assertAlmostEqual(w.st["funding_total"], 0.2)
        w.apply_funding()                                             # the same records again: not applied twice
        self.assertAlmostEqual(w.book()["balance"], 1000.2)
        self.assertEqual(W.funding_payment(2.0, 50.0, 0.001), -0.1)   # a long pays a positive rate


class Safety(unittest.TestCase):
    def test_alert_at_30pct_close_all_and_pause_at_50pct_resume_on_command(self):
        b, w = make()
        b.data.books = {"AAAUSDT": ([(40.0, 1e9)], [(41.0, 1e9)])}
        w.st["pos"] = {"AAAUSDT": {"qty": 10.0, "avg": 100.0, "since": 0}}
        w.marks = {"AAAUSDT": 100.0}
        w.update_live(1.0)
        self.assertEqual(w.st["peak"], 1000.0)
        w.marks = {"AAAUSDT": 69.0}                                   # equity 690: -31%
        w.update_live(2.0)
        self.assertTrue(w.st["dd_alerted"])
        self.assertIn("31% below its peak", b.sent[-1])
        w.update_live(3.0)
        self.assertEqual(len(b.sent), 1)                              # alerted once
        w.marks = {"AAAUSDT": 49.0}                                   # equity 490: -51%
        w.update_live(4.0)
        self.assertTrue(w.st["paused"])
        self.assertEqual(w.st["pos"], {})
        self.assertIn("PAUSED", b.sent[-1])
        w.tick(100.0)                                                 # paused: no rebalance started
        self.assertIsNone(w.job)
        self.assertIn("resumed", w.resume())
        self.assertFalse(w.st["paused"])
        self.assertIsNone(w.st["last_rebalance"])                     # rebalances right away

    def test_delisting_coin_closed_at_once(self):
        b, w = make()
        b.data.info = [sym_info("AAAUSDT", delivery=1_797_500_000_000), sym_info("BBBUSDT")]
        b.data.books = {"AAAUSDT": ([(10.0, 100)], [(10.1, 100)])}
        w.st["pos"] = {"AAAUSDT": {"qty": -3.0, "avg": 10.0, "since": 0}, "BBBUSDT": {"qty": 1.0, "avg": 5.0, "since": 0}}
        w.load_info()
        w.delist_check(1.0)
        self.assertNotIn("AAAUSDT", w.st["pos"])
        self.assertIn("BBBUSDT", w.st["pos"])
        self.assertIn("AAAUSDT closed at market (delisting", b.sent[-1])


class Rebalance(unittest.TestCase):
    def setUp(self):
        self.b, self.w = make()
        fd = self.b.data
        info = []
        for i in range(160):
            s = f"C{i:03d}USDT"
            info.append(sym_info(s))
            vol = 0.01 + 0.001 * i                                    # C159 the wildest
            closes = [10.0 * (1 + vol * (1 if d % 2 else -1)) for d in range(20)]
            fd.klines[s] = series(closes, [1e6 + i] * 20)            # C159 also the biggest volume
            fd.marks[s] = closes[-1]
        for s, base in (("USDCUSDT", "USDC"), ("BTCDOMUSDT", "BTCDOM"), ("DELUSDT", "DEL"), ("PAXGUSDT", "PAXG"),
                        ("XAUTUSDT", "XAUT")):
            info.append(sym_info(s, delivery=1_797_500_000_000 if s == "DELUSDT" else 4133404800000, base=base))
            fd.klines[s] = series([1.0 + 0.3 * (d % 2) for d in range(20)], [1e12] * 20)
            fd.marks[s] = 1.0
        fd.info = info

    def test_dry_compute_universe_wild_targets(self):
        p = self.w.compute(NOW)
        self.assertEqual(len(p["universe"]), 150)
        self.assertNotIn("USDCUSDT", p["universe"])
        self.assertNotIn("BTCDOMUSDT", p["universe"])
        self.assertNotIn("DELUSDT", p["universe"])
        self.assertEqual(p["universe"][0], "C159USDT")                # highest volume first
        self.assertEqual(p["wild"], [f"C{i:03d}USDT" for i in range(159, 129, -1)])
        self.assertAlmostEqual(p["targets"]["C159USDT"], -75.0)
        self.assertAlmostEqual(p["targets"]["C020USDT"], 18.75)
        self.assertAlmostEqual(sum(p["targets"].values()), 0.0)

    def test_full_rebalance_reaches_targets_and_logs(self):
        w, fd = self.w, self.b.data
        fd.bt = {s: (m * 0.999, m * 1.001) for s, m in fd.marks.items()}
        fd.books = {s: ([(m * 0.999, 1e6)], [(m * 1.001, 1e6)]) for s, m in fd.marks.items()}
        job = {"started": NOW}
        w.build_plan(job, NOW)
        self.assertNotIn("error", job)
        w.start_rebalance(job, NOW)
        self.assertEqual(len(w.st["orders"]), 150)
        self.b.last = {s: m * 0.99 if True else m for s, m in fd.marks.items()}
        for o in w.st["orders"]:                                      # sells trade through above
            if o["qty"] < 0:
                self.b.last[o["symbol"]] = fd.marks[o["symbol"]] * 1.01
        w.work_orders(NOW)
        self.assertEqual(w.st["orders"], [])
        gross, net, nl, ns = w.exposure()
        self.assertEqual((nl, ns), (120, 30))
        self.assertLess(abs(net), 2.0)                                # step rounding only
        self.assertAlmostEqual(gross, 4500, delta=6)                  # 2.25 x E per side after netting
        with open(os.path.join(w.dir, "decisions.csv")) as fh:
            rows = list(csv.DictReader(fh))
        self.assertEqual(len(rows), 150)
        self.assertEqual((rows[0]["wild_rank"], rows[0]["symbol"]), ("1", "C159USDT"))
        self.assertIn("WILD SHORT NEUTRAL rebalanced", self.b.sent[-1])
        self.assertIn("30 short", self.b.sent[-1])
        self.assertFalse(w.due(NOW + 3600))                           # once a day
        self.assertTrue(w.due(NOW + 86_400))

    def test_same_list_resize_keeps_the_list_and_the_day(self):
        w, fd = self.w, self.b.data
        fd.bt = {s: (m * 0.999, m * 1.001) for s, m in fd.marks.items()}
        fd.books = {s: ([(m * 0.999, 1e6)], [(m * 1.001, 1e6)]) for s, m in fd.marks.items()}
        w.st["universe"] = [f"C{i:03d}USDT" for i in range(150)]
        w.st["wild"] = [f"C{i:03d}USDT" for i in range(30)]           # an older list, not today's ranking
        w.st["last_rebalance"] = {"ts": NOW - 600, "latest_day": "2026-12-10"}
        w.st["day"] = {"key": "x", "e0": 1000.0, "fees": 0.0, "funding": 0.0}
        for s in w.st["universe"]:                                     # held at the old 15 / -60 sizes
            q = (-60.0 if s in w.st["wild"] else 15.0) / fd.marks[s]
            w.st["pos"][s] = {"qty": q, "avg": fd.marks[s], "since": 0}
        w.st["resize_same_list"] = True
        w.tick(NOW)
        while w.job is not None and not w.job.get("done"):
            import time as _t
            _t.sleep(0.01)
        self.b.last = {s: m * 0.99 for s, m in fd.marks.items()}
        w.tick(NOW + 1)                                               # starts the orders
        for o in w.st["orders"]:
            if o["qty"] < 0:
                self.b.last[o["symbol"]] = fd.marks[o["symbol"]] * 1.01
        w.work_orders(NOW + 2, force=False)
        w.work_orders(NOW + 700)
        self.assertNotIn("resize_same_list", w.st)
        self.assertEqual(w.st["wild"][0], "C000USDT")                  # the stored list, not re-ranked
        self.assertEqual(w.st["day"]["key"], "x")                      # no new day row
        self.assertFalse(os.path.exists(os.path.join(w.dir, "daily.csv")))
        gross, net, nl, ns = w.exposure()
        self.assertAlmostEqual(gross, 4500, delta=6)
        self.assertIn("resized", self.b.sent[-1])
        self.assertFalse(w.due(NOW + 3600))

    def test_abnormal_funding_out_before_ranking_held_coin_closed_and_logged(self):
        w, fd = self.w, self.b.data
        fd.rates["C159USDT"], fd.intervals["C159USDT"] = -0.0028, 1     # the wildest coin, hourly, -2.24% / 8h
        fd.rates["C150USDT"] = 0.0015                                   # a WILD coin, 8 h, +0.15%
        fd.rates["C020USDT"] = -0.0011                                  # a basket long, -0.11%
        p = w.compute(NOW)
        self.assertEqual(set(p["funding_x"]), {"C159USDT", "C150USDT", "C020USDT"})
        for x in ("C159USDT", "C150USDT", "C020USDT", "PAXGUSDT", "XAUTUSDT"):
            self.assertNotIn(x, p["universe"])
            self.assertNotIn(x, p["targets"])
        self.assertEqual(len(p["universe"]), 150)                       # 160 - 3 abnormal: still a full 150
        self.assertEqual(len(p["wild"]), 30)
        self.assertEqual(p["wild"][0], "C158USDT")                      # the 30 wildest of the rest
        self.assertNotIn("C150USDT", p["wild"])
        self.assertIn("C128USDT", p["wild"])
        # held positions in two coins that turned abnormal: closed at this rebalance, logged as skip_funding
        fd.bt = {s: (m * 0.999, m * 1.001) for s, m in fd.marks.items()}
        fd.books = {s: ([(m * 0.999, 1e6)], [(m * 1.001, 1e6)]) for s, m in fd.marks.items()}
        w.st["pos"]["C159USDT"] = {"qty": -75.0 / fd.marks["C159USDT"], "avg": fd.marks["C159USDT"], "since": 0}
        w.st["pos"]["C020USDT"] = {"qty": 18.75 / fd.marks["C020USDT"], "avg": fd.marks["C020USDT"], "since": 0}
        job = {"started": NOW}
        w.build_plan(job, NOW)
        w.start_rebalance(job, NOW)
        closes = {o["symbol"]: o["qty"] for o in w.st["orders"] if o["reason"] == "close"}
        self.assertAlmostEqual(closes["C159USDT"], 75.0 / fd.marks["C159USDT"], places=3)
        self.assertAlmostEqual(closes["C020USDT"], -18.75 / fd.marks["C020USDT"], places=3)
        w.work_orders(NOW + 700)
        self.assertNotIn("C159USDT", w.st["pos"])
        self.assertNotIn("C020USDT", w.st["pos"])
        with open(os.path.join(w.dir, "decisions.csv")) as fh:
            rows = {r["symbol"]: r for r in csv.DictReader(fh)}
        self.assertEqual(rows["C159USDT"]["action"], "skip_funding")
        self.assertEqual(rows["C159USDT"]["funding_8h_pct"], "-2.2400")
        self.assertEqual(rows["C150USDT"]["action"], "skip_funding")    # not held: logged with no order
        self.assertEqual(rows["C150USDT"]["funding_8h_pct"], "0.1500")
        self.assertIn("Abnormal funding (|8h| > 0.10%): 3 coins left out (C159, C150, C020)", self.b.sent[-1])

    def test_decisions_header_gains_the_funding_column(self):
        w = self.w
        old = W.DECISION_COLS[:-1]
        path = os.path.join(w.dir, "decisions.csv")
        with open(path, "w", newline="") as fh:
            cw = csv.DictWriter(fh, fieldnames=old)
            cw.writeheader()
            cw.writerow({c: "x" for c in old})
        w.append("decisions.csv", W.DECISION_COLS, [{c: "y" for c in W.DECISION_COLS}])
        with open(path) as fh:
            rows = list(csv.DictReader(fh))
        self.assertEqual(list(rows[0]), W.DECISION_COLS)
        self.assertEqual((rows[0]["symbol"], rows[0]["funding_8h_pct"], rows[1]["funding_8h_pct"]), ("x", "", "y"))

    def test_incomplete_data_skips_the_day_with_an_alert(self):
        fd = self.b.data
        for i in range(70):
            fd.klines[f"C{i:03d}USDT"] = series([10.0] * 10, [1.0] * 10)   # too short: 90 valid coins left
        job = {"started": NOW}
        self.w.build_plan(job, NOW)
        self.w.start_rebalance(job, NOW)
        self.assertEqual(self.w.st["orders"], [])
        self.assertIn("daily data incomplete - only 90 coins", self.b.sent[-1])
        self.assertTrue(self.w.st["last_rebalance"]["skipped"])


if __name__ == "__main__":
    unittest.main()


class Retire(unittest.TestCase):
    """16 Dec 2026: retired by default (WILD_RETIRED unset): the first tick closes everything at market, then idle."""
    def test_default_is_retired(self):
        self.assertTrue(W.load_cfg({})["retired"])

    def test_first_tick_closes_all_at_market_then_idle(self):
        b, w = make(W.load_cfg({}))
        b.data.books = {"AAAUSDT": ([(99.0, 4.0), (98.0, 100.0)], [(101.0, 100.0)]),
                        "BBBUSDT": ([(9.9, 100.0)], [(10.0, 2.0), (10.2, 100.0)])}
        b.data.marks = {"AAAUSDT": 99.5, "BBBUSDT": 10.05}
        w.st["pos"] = {"AAAUSDT": {"qty": 10.0, "avg": 100.0, "since": 0}, "BBBUSDT": {"qty": -5.0, "avg": 10.0, "since": 0}}
        w.st["fees_total"], w.st["funding_total"] = 1.0, -2.0
        w.st["day"] = {"key": "2026-12-16", "e0": 1000.0, "fees": 0.0, "funding": 0.0}
        w.tick(1_797_400_000.0)
        self.assertEqual(w.st["pos"], {})
        # long 10 sold into the bids: 4 @ 99 + 6 @ 98 = 984; short 5 bought from the asks: 2 @ 10 + 3 @ 10.2 = 50.6
        fee = (984.0 + 50.6) * 0.0005 * 1.18
        real = (984.0 - 1000.0) + (50.0 - 50.6)
        self.assertAlmostEqual(w.book()["balance"], 1000.0 + real - fee, places=6)
        r = w.st["retired"]
        self.assertEqual(r["closed_positions"], 2)
        self.assertAlmostEqual(r["close_fees"], fee, places=6)
        self.assertAlmostEqual(r["fees_total"], 1.0 + fee, places=6)
        self.assertEqual(r["funding_total"], -2.0)
        self.assertEqual(r["curve"][0]["balance"], 1000.0)
        self.assertAlmostEqual(r["curve"][-1]["balance"], round(w.book()["balance"], 4))
        self.assertTrue(w.st["paused"])
        self.assertEqual(b.sent, [])                                  # no Telegram
        self.assertEqual(b.events[-1][0], "WILD_RETIRED")
        with open(os.path.join(w.dir, "orders.csv")) as fh:
            rows = list(csv.DictReader(fh))
        self.assertEqual({x["reason"] for x in rows}, {"MANUAL CLOSE (retire)"})
        with open(os.path.join(w.dir, "daily.csv")) as fh:
            self.assertEqual(len(list(csv.DictReader(fh))), 1)        # the last (partial) day
        bal = w.book()["balance"]
        n = len(b.data.calls)
        w.tick(1_797_500_000.0)                                       # later ticks: nothing at all
        w.tick(1_797_600_000.0)
        self.assertEqual(len(b.data.calls), n)
        self.assertIsNone(w.job)
        self.assertEqual(w.book()["balance"], bal)
        self.assertIn("retired", w.resume())
        self.assertIn("RETIRED", w.startup_line())

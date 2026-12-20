"""16 Dec 2026: FUNDING FLUSH (funding_flush.py). 4h return, ranking, sizing, the T-1 min record, the T+5 min entry,
exits (60 min, before the next settlement after an interval change, stop, liquidation, safety), funding, the manual
close and the trades.csv / own log rows. No network: fake Binance data."""
import csv
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import funding_flush as F  # noqa: E402

T = 1_797_408_000_000            # a settlement (ms), 16 Dec 2026 08:00 UTC
H = 3_600_000


class FakeData:
    def __init__(self):
        self.pi, self.qv, self.info, self.fr, self.kl, self.calls = {}, {}, [], {}, {}, []

    def request(self, method, path, params=None):
        self.calls.append((path, (params or {}).get("symbol")))
        if path == "/fapi/v1/exchangeInfo":
            return {"symbols": [{"symbol": s, "contractType": "PERPETUAL", "quoteAsset": "USDT", "status": st}
                                for s, st in self.info]}
        if path == "/fapi/v1/ticker/24hr":
            return [{"symbol": s, "quoteVolume": str(v), "lastPrice": "999999"} for s, v in self.qv.items()]
        if path == "/fapi/v1/premiumIndex":
            if params and params.get("symbol"):
                x = self.pi[params["symbol"]]
                return {"symbol": params["symbol"], "lastFundingRate": str(x[0]), "nextFundingTime": x[1], "markPrice": str(x[2])}
            return [{"symbol": s, "lastFundingRate": str(r), "nextFundingTime": n, "markPrice": str(m)}
                    for s, (r, n, m) in self.pi.items()]
        if path == "/fapi/v1/fundingRate":
            if params["symbol"] not in self.fr:
                raise RuntimeError("HTTP 500")
            return [{"symbol": params["symbol"], "fundingTime": T, "fundingRate": str(self.fr[params["symbol"]])}]
        if path == "/fapi/v1/klines":
            return self.kl.get(params["symbol"], [])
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


def kl(closes_by_open):
    return [[o * 1000, "0", "0", "0", str(c), "0"] for o, c in sorted(closes_by_open.items())]


def make():
    b = FakeBot()
    f = F.Flush(b, F.load_cfg({}))
    f.ensure_books()
    d = b.data
    d.info = [("AAAUSDT", "TRADING"), ("BBBUSDT", "TRADING"), ("CCCUSDT", "TRADING"), ("DDDUSDT", "SETTLING")]
    d.qv = {"AAAUSDT": 50e6, "BBBUSDT": 30e6, "CCCUSDT": 19e6, "DDDUSDT": 90e6}
    return b, f


def drop_klines(t_ms, ret):
    t = t_ms // 1000
    return kl({t - 4 * 3600 - 300: 100.0, t - 300: 100.0 * (1 + ret), t - 600: 95.0})


class Rules(unittest.TestCase):
    def test_ret_4h_uses_candles_ending_at_t_and_t_minus_4h(self):
        self.assertAlmostEqual(F.ret_4h([{"time": k[0] // 1000, "close": float(k[4])} for k in drop_klines(T, -0.08)], T), -0.08)
        self.assertIsNone(F.ret_4h([], T))

    def test_rank_most_negative_first(self):
        c = [{"symbol": "A", "rate": -0.002}, {"symbol": "B", "rate": -0.005}, {"symbol": "C", "rate": -0.001}]
        self.assertEqual([x["symbol"] for x in F.rank_signals(c, 2)], ["B", "A"])

    def test_size_25pct_margin_5x(self):
        m, n, q = F.size(1000.0, 2.0, F.load_cfg({}))
        self.assertEqual((m, n, q), (250.0, 1250.0, 625.0))

    def test_costs_about_0_19pct_round_trip(self):
        c = F.load_cfg({})
        rt = 2 * c["taker_fee"] + 2 * c["slip"]
        self.assertAlmostEqual(rt, 0.00198, places=6)                  # ~0.19-0.20% round trip

    def test_funding_on_short_pays_when_negative(self):
        self.assertAlmostEqual(F.funding_on_short(10, 2.0, -0.001), 0.02)


class Flow(unittest.TestCase):
    def setup_signal(self, b, f, rate=-0.002, ret=-0.08, sym="AAAUSDT", nft_next=T + 8 * H):
        b.data.pi = {sym: (rate, T, 1.0), "BBBUSDT": (0.0001, T, 5.0), "CCCUSDT": (-0.01, T, 3.0)}
        f.tick(T / 1000 - 60)                                   # T - 1 min: predicted rate recorded
        self.assertIn(f"{sym}|{T}", f.st["recorded"])
        self.assertNotIn(f"CCCUSDT|{T}", f.st["recorded"])      # 24h volume below $20M: not in the universe
        b.data.pi[sym] = (-0.0001, nft_next, 1.0)               # after settlement: next time, new prediction
        b.data.fr[sym] = rate
        b.data.kl[sym] = drop_klines(T, ret)
        b.px = {sym: 1.0}

    def test_entry_at_t_plus_5_then_time_exit_60_min(self):
        b, f = make()
        self.setup_signal(b, f)
        f.tick(T / 1000 + 200)                                  # T + 3:20: nothing yet
        self.assertEqual(f.st["pos"], [])
        f.tick(T / 1000 + 310)                                  # T + 5 min
        self.assertEqual(len(f.st["pos"]), 1)
        p = f.st["pos"][0]
        self.assertAlmostEqual(p["entry"], 1.0 * (1 - 0.0004))
        self.assertAlmostEqual(p["notional"], 1250.0)
        self.assertAlmostEqual(p["stop"], p["entry"] * 1.15)
        self.assertEqual(p["exit_by"], T / 1000 + 3600)
        self.assertEqual(p["interval_h"], 8)
        self.assertIn("SHORT AAAUSDT", b.sent[-1])
        b.px = {"AAAUSDT": 0.9}
        f.tick(T / 1000 + 3000)                                 # still open
        self.assertEqual(len(f.st["pos"]), 1)
        f.tick(T / 1000 + 3605)
        self.assertEqual(f.st["pos"], [])
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            r = list(csv.DictReader(fh))[0]
        self.assertEqual(r["exit_reason"], "TIME EXIT (60 min)")
        exit_px = 0.9 * 1.0004
        qty = 1250.0 / p["entry"]
        gross = (p["entry"] - exit_px) * qty
        fees = (p["entry"] + exit_px) * qty * 0.0005 * 1.18
        self.assertAlmostEqual(float(r["pnl_usd"]), gross - fees, places=3)
        self.assertAlmostEqual(f.book()["balance"], 1000 + gross - fees, places=6)
        self.assertEqual(float(r["funding_paid"]), 0.0)
        with open(b.trades_file) as fh:
            t = list(csv.DictReader(fh))[0]
        self.assertEqual((t["strategy"], t["side"], t["exit_reason"]), ("FUNDING FLUSH", "SHORT", "TIME EXIT (60 min)"))
        self.assertIn("funding -0.2000%", t["setup"])
        self.assertIn("EXIT AAAUSDT (TIME EXIT (60 min))", b.sent[-1])

    def test_paused_no_entry_but_open_trade_exits_normally(self):
        """20 Dec 2026: FLUSH_PAUSED=1 - a full signal is logged as paused, no entry; a trade opened before the
        pause still exits by its normal rules; the balance is untouched"""
        b, f = make()
        self.setup_signal(b, f)
        f.tick(T / 1000 + 310)
        self.assertEqual(len(f.st["pos"]), 1)                       # opened before the pause
        f.c = F.load_cfg({"FLUSH_PAUSED": "1"})                     # the bot restarted with the pause on
        bal = f.book()["balance"]
        t2 = T + 3600 * 1000
        b.data.pi["BBBUSDT"] = (-0.003, t2, 5.0)
        f.tick(t2 / 1000 - 60)                                      # BBB recorded for the next settlement
        b.data.pi["BBBUSDT"] = (-0.0001, t2 + 8 * H, 5.0)
        b.data.fr["BBBUSDT"] = -0.003
        b.data.kl["BBBUSDT"] = drop_klines(t2, -0.10)
        b.px = {"AAAUSDT": 1.0, "BBBUSDT": 5.0}
        f.tick(t2 / 1000 + 310)
        self.assertEqual([p["symbol"] for p in f.st["pos"]], [])   # AAA left at its 60-min exit, BBB not entered
        self.assertIn("paused", f.st["last_check"]["checked"][0]["result"])
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            r = list(csv.DictReader(fh))
        self.assertEqual([x["exit_reason"] for x in r], ["TIME EXIT (60 min)"])
        self.assertAlmostEqual(f.book()["balance"], bal + float(r[0]["pnl_usd"]), places=4)
        self.assertIn("PAUSED", f.startup_line())
        self.assertIn("PAUSED", f.status_lines()[0])

    def test_no_entry_when_drop_too_small_or_rate_not_settled_deep(self):
        b, f = make()
        self.setup_signal(b, f, ret=-0.03)
        f.tick(T / 1000 + 310)
        self.assertEqual(f.st["pos"], [])
        self.assertEqual(f.st["last_check"]["checked"][0]["result"], "4h drop too small")

    def test_settled_rate_fallback_to_predicted(self):
        b, f = make()
        self.setup_signal(b, f)
        del b.data.fr["AAAUSDT"]                                # fundingRate call fails
        f.tick(T / 1000 + 310)
        self.assertEqual(f.st["pos"][0]["rate_src"], "predicted")

    def test_interval_switch_to_1h_exits_5_min_before_next_settlement(self):
        b, f = make()
        self.setup_signal(b, f, nft_next=T + 8 * H)
        f.tick(T / 1000 + 310)
        b.data.pi["AAAUSDT"] = (-0.0001, T + H, 1.0)            # Binance switched the coin to 1h
        f.tick(T / 1000 + 400)
        p = f.st["pos"][0]
        self.assertEqual(p["exit_by"], (T + H) / 1000 - 300)
        f.tick((T + H) / 1000 - 290)
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            self.assertEqual(list(csv.DictReader(fh))[0]["exit_reason"], "PRE-FUNDING EXIT")

    def test_entry_skipped_when_next_settlement_too_close(self):
        b, f = make()
        self.setup_signal(b, f, nft_next=T + 6 * 60 * 1000)     # next settlement at T + 6 min
        f.tick(T / 1000 + 310)
        self.assertEqual(f.st["pos"], [])

    def test_stop_and_liquidation(self):
        b, f = make()
        self.setup_signal(b, f)
        f.tick(T / 1000 + 310)
        e = f.st["pos"][0]["entry"]
        b.px = {"AAAUSDT": e * 1.16}
        f.tick(T / 1000 + 330)
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            r = list(csv.DictReader(fh))[-1]
        self.assertEqual(r["exit_reason"], "STOP")
        self.assertAlmostEqual(float(r["exit_price"]), e * 1.16 * 1.0004, places=6)
        b2, f2 = make()
        self.setup_signal(b2, f2)
        f2.tick(T / 1000 + 310)
        bal0 = f2.book()["balance"]
        p = f2.st["pos"][0]
        b2.px = {"AAAUSDT": p["entry"] * 1.2}
        f2.tick(T / 1000 + 330)
        self.assertAlmostEqual(f2.book()["balance"], bal0 - p["margin"] - p["fee_in"], places=6)
        with open(os.path.join(f2.dir, "trades.csv")) as fh:
            self.assertEqual(list(csv.DictReader(fh))[-1]["exit_reason"], "LIQUIDATED")

    def test_open_at_a_settlement_pays_funding_and_alerts(self):
        b, f = make()
        self.setup_signal(b, f)
        f.tick(T / 1000 + 310)
        p = f.st["pos"][0]
        p["exit_by"] = T / 1000 + 10**6                                   # pretend the exits were missed
        p["nft"] = T + H
        b.data.pi["AAAUSDT"] = (-0.003, T + 2 * H, 1.0)
        b.data.fr["AAAUSDT"] = -0.003
        f._t["pi"] = 0
        f.tick((T + H) / 1000 + 30)
        self.assertEqual(f.st["pos"], [])
        self.assertTrue(any("WARNING" in m and "funding paid" in m for m in b.sent))
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            r = list(csv.DictReader(fh))[-1]
        self.assertEqual(r["exit_reason"], "SAFETY EXIT")
        self.assertGreater(float(r["funding_paid"]), 0)

    def test_safety_exit_1_min_before_settlement(self):
        b, f = make()
        self.setup_signal(b, f)
        f.tick(T / 1000 + 310)
        f.st["pos"][0]["exit_by"] = T / 1000 + 10**6
        f.tick((T + 8 * H) / 1000 - 50)
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            self.assertEqual(list(csv.DictReader(fh))[-1]["exit_reason"], "SAFETY EXIT")

    def test_max_4_open_most_negative_first(self):
        b, f = make()
        syms = [f"S{i}USDT" for i in range(6)]
        b.data.info = [(s, "TRADING") for s in syms]
        b.data.qv = {s: 40e6 for s in syms}
        b.data.pi = {s: (-0.001 - i * 0.001, T, 1.0) for i, s in enumerate(syms)}
        f._t = {k: 0 for k in f._t}
        f.tick(T / 1000 - 60)
        for i, s in enumerate(syms):
            b.data.pi[s] = (0.0, T + 8 * H, 1.0)
            b.data.fr[s] = -0.001 - i * 0.001
            b.data.kl[s] = drop_klines(T, -0.1)
        b.px = {s: 1.0 for s in syms}
        f.tick(T / 1000 + 310)
        self.assertEqual([p["symbol"] for p in f.st["pos"]], ["S5USDT", "S4USDT", "S3USDT", "S2USDT"])
        self.assertEqual(sum(1 for c in f.st["last_check"]["checked"] if c["result"] == "no free slot"), 2)

    def test_manual_close_from_telegram(self):
        b, f = make()
        self.setup_signal(b, f)
        f.tick(T / 1000 + 310)
        self.assertIn("closed (paper)", f.command("/ffclose aaa"))
        self.assertEqual(f.st["pos"], [])
        self.assertIn("no open position", f.command("/ffclose all"))
        self.assertIn("FUNDING FLUSH:", f.command("/ff"))


if __name__ == "__main__":
    unittest.main()


class ProfitTrail(unittest.TestCase):
    """17 Dec 2026: the profit trail (5% start, 5% gap), the PROFIT TRAIL exit, 5 s price checks"""
    def open_trade(self):
        b, f = make()
        Flow.setup_signal(Flow(), b, f)
        f.tick(T / 1000 + 310)
        p = f.st["pos"][0]
        return b, f, p

    def test_rule(self):
        c = F.load_cfg({})
        self.assertEqual(F.trail_stop(100.0, 95.1, 115.0, c), (115.0, False))        # 4.9% below: no trail
        s, on = F.trail_stop(100.0, 95.0, 115.0, c)                                    # exactly 5%: starts
        self.assertTrue(on)
        self.assertAlmostEqual(s, 99.75)
        self.assertEqual(F.trail_stop(100.0, 96.0, 99.75, c)[0], 99.75)               # never up
        self.assertEqual((c["price_every_s"], c["trail_start"], c["trail_gap"]), (5, 0.05, 0.05))

    def test_no_trail_below_5pct(self):
        b, f, p = self.open_trade()
        b.px = {"AAAUSDT": p["entry"] * 0.951}
        f.check_exits(T / 1000 + 400, minute=False)
        self.assertFalse(p["trail_on"])
        self.assertAlmostEqual(p["stop"], p["orig_stop"])
        self.assertAlmostEqual(p["low"], p["entry"] * 0.951)

    def test_starts_at_5pct_one_message_and_never_up(self):
        b, f, p = self.open_trade()
        n0 = len(b.sent)
        b.px = {"AAAUSDT": p["entry"] * 0.95}
        f.check_exits(T / 1000 + 400, minute=False)
        self.assertTrue(p["trail_on"])
        self.assertAlmostEqual(p["stop"], p["entry"] * 0.95 * 1.05)
        self.assertEqual(len(b.sent), n0 + 1)
        self.assertIn("PROFIT TRAIL ON", b.sent[-1])
        b.px = {"AAAUSDT": p["entry"] * 0.90}                                           # new low: stop down
        f.check_exits(T / 1000 + 405, minute=False)
        self.assertAlmostEqual(p["stop"], p["entry"] * 0.90 * 1.05)
        self.assertEqual(len(b.sent), n0 + 1)                                           # no message per move
        s = p["stop"]
        b.px = {"AAAUSDT": p["entry"] * 0.93}                                           # bounce, under the stop
        f.check_exits(T / 1000 + 410, minute=False)
        self.assertEqual(p["stop"], s)                                                  # never up
        self.assertEqual([e[0] for e in b.events].count("FLUSH_TRAIL"), 2)
        self.assertIn("trail on", f.status_lines()[1])

    def test_restart_keeps_the_trail(self):
        import json
        b, f, p = self.open_trade()
        b.px = {"AAAUSDT": p["entry"] * 0.92}
        f.check_exits(T / 1000 + 400, minute=False)
        b.state = json.loads(json.dumps(b.state))
        f2 = F.Flush(b, F.load_cfg({}))
        p2 = f2.st["pos"][0]
        self.assertTrue(p2["trail_on"])
        self.assertAlmostEqual(p2["stop"], p["entry"] * 0.92 * 1.05)
        self.assertAlmostEqual(p2["orig_stop"], p["entry"] * 1.15)

    def test_jump_past_the_stop_fills_at_the_worse_price(self):
        b, f, p = self.open_trade()
        b.px = {"AAAUSDT": p["entry"] * 0.90}
        f.check_exits(T / 1000 + 400, minute=False)
        stop = p["stop"]
        b.px = {"AAAUSDT": stop * 1.02}                                                 # gaps 2% through the stop
        f.check_exits(T / 1000 + 405, minute=False)
        self.assertEqual(f.st["pos"], [])
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            r = list(csv.DictReader(fh))[0]
        self.assertEqual(r["exit_reason"], "PROFIT TRAIL")
        self.assertAlmostEqual(float(r["exit_price"]), stop * 1.02 * 1.0004, places=6)
        self.assertAlmostEqual(float(r["orig_stop"]), p["entry"] * 1.15, places=6)
        self.assertEqual(r["trail"], "on")
        self.assertGreater(float(r["pnl_usd"]), 0)

    def test_profit_trail_fill_uses_the_book_like_a_stop(self):
        import bookimpact as BI
        b, f, p = self.open_trade()
        b.px = {"AAAUSDT": p["entry"] * 0.90}
        f.check_exits(T / 1000 + 400, minute=False)
        stop = p["stop"]
        inner = b.data

        class D:
            def request(self, m, path, params=None):
                if path == "/fapi/v1/depth":
                    return {"bids": [], "asks": [[str(stop * 1.01), "1e9"]]}            # the book is above the stop
                return inner.request(m, path, params)
        b.data = D()
        b.px = {"AAAUSDT": stop * 1.0001}
        f.check_exits(T / 1000 + 405, minute=False)
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            r = list(csv.DictReader(fh))[0]
        self.assertEqual((r["exit_reason"], r["exit_slip_used"]), ("PROFIT TRAIL", "book"))
        self.assertAlmostEqual(float(r["exit_price"]), stop * 1.01, places=6)
        self.assertIsNotNone(BI)

    def test_untrailed_stop_is_still_STOP(self):
        b, f, p = self.open_trade()
        b.px = {"AAAUSDT": p["stop"] * 1.001}
        f.check_exits(T / 1000 + 400, minute=False)
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            self.assertEqual(list(csv.DictReader(fh))[0]["exit_reason"], "STOP")

    def test_time_and_safety_exits_with_trail_on(self):
        b, f, p = self.open_trade()
        b.px = {"AAAUSDT": p["entry"] * 0.90}
        f.check_exits(T / 1000 + 400, minute=False)
        f.check_exits(T / 1000 + 3605, minute=False)                                    # 60 min still applies
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            self.assertEqual(list(csv.DictReader(fh))[0]["exit_reason"], "TIME EXIT (60 min)")
        b, f, p = self.open_trade()
        b.px = {"AAAUSDT": p["entry"] * 0.90}
        p["nft"] = T + 30 * 60_000                                                       # settlement in 30 min
        p["exit_by"] = (T + 30 * 60_000) / 1000 - 300
        f.check_exits(T / 1000 + 1500 + 10, minute=False)                               # pre-funding
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            self.assertEqual(list(csv.DictReader(fh))[0]["exit_reason"], "PRE-FUNDING EXIT")
        b, f, p = self.open_trade()
        b.px = {"AAAUSDT": p["entry"] * 0.90}
        p["nft"] = T + 30 * 60_000
        p["exit_by"] = T / 1000 + 10 ** 6
        f.check_exits((T + 30 * 60_000) / 1000 - 50, minute=False)                       # 50 s before: safety
        with open(os.path.join(f.dir, "trades.csv")) as fh:
            self.assertEqual(list(csv.DictReader(fh))[0]["exit_reason"], "SAFETY EXIT")

    def test_price_snapshot_is_fresh(self):
        b, f, p = self.open_trade()
        seen = []
        b.all_prices = lambda max_age=2.0: (seen.append(max_age), b.px)[1]
        f.check_exits(T / 1000 + 400, minute=False)
        self.assertEqual(seen, [4.0])

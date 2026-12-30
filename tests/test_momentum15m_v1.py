"""30 Dec 2026: the retired v1 (momentum15m_v1.py, kept for tools/mom15_split.py). 19 Dec 2026: MOMENTUM 15M. r15 / market median / rel, the stop (3 candles, cap 5%, floor 0.3%),
the universe (top 100, exclusions), the full check -> capped IOC entry -> stop / 60-min exit path, the cap when price
ran, slots and one trade per coin, volume order, partial fills, funding, loss <= margin, a late check, a restart with
an open trade, the logs and the weekly summary. No network."""
import csv
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import momentum15m_v1 as M  # noqa: E402

CLOSE = 1_797_408_000            # a 5m close (16 Dec 2026 08:00 UTC)
C = M.load_cfg({})


def bars(c0=100.0, c_last=100.0, hi=None, lo=None):
    """4 candles ending at CLOSE: closes c0, c0, c0, c_last (+ the unfinished one)"""
    out = []
    for i, c in enumerate((c0, c0, c0, c_last)):
        t = CLOSE - M.M5 * (4 - i)
        out.append({"t": t, "o": c0, "h": max(c0, c) * 1.002, "l": min(c0, c) * 0.998, "c": c})
    if hi is not None:
        out[-1]["h"] = hi
    if lo is not None:
        out[-1]["l"] = lo
    out.append({"t": CLOSE, "o": c_last, "h": c_last, "l": c_last, "c": c_last})
    return out


class FakeData:
    def __init__(self):
        self.kl, self.qv, self.books, self.fr, self.nft = {}, {}, {}, {}, {}
        self.info = []

    def request(self, method, path, params=None):
        p = params or {}
        if path == "/fapi/v1/ticker/24hr":
            return [{"symbol": s, "quoteVolume": str(v)} for s, v in self.qv.items()]
        if path == "/fapi/v1/klines":
            return [[k["t"] * 1000, str(k["o"]), str(k["h"]), str(k["l"]), str(k["c"]), "0", 0, "0"]
                    for k in self.kl.get(p["symbol"], [])]
        if path == "/fapi/v1/premiumIndex":
            return {"symbol": p["symbol"], "nextFundingTime": self.nft.get(p["symbol"], 0)}
        if path == "/fapi/v1/fundingRate":
            r = self.fr.get(p["symbol"])
            return [] if r is None else [{"fundingTime": r[0], "fundingRate": str(r[1]), "markPrice": str(r[2])}]
        if path == "/fapi/v1/exchangeInfo":
            return {"symbols": [{"symbol": s, "baseAsset": s[:-4], "contractType": "PERPETUAL", "quoteAsset": "USDT",
                                 "status": "TRADING", "underlyingType": u,
                                 "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                             {"filterType": "LOT_SIZE", "stepSize": "0.001"},
                                             {"filterType": "MIN_NOTIONAL", "notional": "5"}]} for s, u in self.info]}
        raise AssertionError(path)

    def orderbook(self, sym, depth=100):
        return self.books[sym]


def deep_book(px, qty=1000.0, tick=0.01):
    bids = [(round(px - tick * (i + 1), 2), qty) for i in range(50)]
    asks = [(round(px + tick * (i + 1), 2), qty) for i in range(50)]
    return bids, asks


class FakeBot:
    def __init__(self, state=None, data_dir=None):
        import bot
        self.cfg = {"data_dir": data_dir or tempfile.mkdtemp()}
        self.state = state if state is not None else {"books": {}}
        self.data = FakeData()
        self.sent, self.events, self.px = [], [], {}
        self.new_book = bot.Bot.new_book
        self.tg = type("T", (), {"send": lambda _s, m: self.sent.append(m)})()
        self.trades_file = os.path.join(self.cfg["data_dir"], "trades.csv")
        if not os.path.exists(self.trades_file):
            with open(self.trades_file, "w") as fh:
                fh.write("open_time_ist,close_time_ist,mode,symbol,side,contracts,entry,stop_loss,take_profit,"
                         "exit_price,exit_reason,gross_pnl_usd,est_fees_usd,net_pnl_usd,net_pnl_inr,strategy,"
                         "book_balance_usd,setup,entry_ref,entry_avg,entry_slip_pct,exit_slip_pct,exit_trigger,"
                         "exit_trigger_slip_pct,pnl_pct_margin,strategy_name\n")

    def event(self, typ, **kw):
        self.events.append((typ, kw))

    def save_state(self):
        pass

    def all_prices(self, max_age=2.0):
        return self.px

    def inr(self, usd):
        return usd * 85


def make(n=60, movers=None):
    """n flat coins (+0.1% in 15 min) + movers {sym: (last close, hi, lo)}; universe = all of them"""
    b = FakeBot()
    syms = [f"C{i:02d}USDT" for i in range(n)]
    for s in syms:
        b.data.kl[s] = bars(100.0, 100.1)
        b.data.qv[s] = 1e8
        b.data.books[s] = deep_book(100.1)
    for s, (c, hi, lo) in (movers or {}).items():
        b.data.kl[s] = bars(100.0, c, hi, lo)
        b.data.qv[s] = 5e8
        b.data.books[s] = deep_book(c)
        syms.append(s)
    b.data.info = [(s, "COIN") for s in syms]
    m = M.Momentum(b, dict(C))
    m.sleep = lambda s: None
    m.load_info()
    m.load_qvol()
    m.st["universe"] = {"month": "2026-12", "symbols": syms}
    m.ensure_books()
    return b, m


def rows(m, name):
    with open(os.path.join(m.dir, name), newline="") as fh:
        return list(csv.DictReader(fh))


class Rules(unittest.TestCase):
    def test_r15_median_rel(self):
        r = {"A": 0.01, "B": 0.0, "C": -0.01, "UP": 0.12, "DN": -0.095}
        mkt, sigs = M.find_signals(r, 0.10)
        self.assertAlmostEqual(mkt, 0.0)
        self.assertEqual([(s, side) for s, side, _, _ in sigs], [("UP", "LONG")])
        mkt, sigs = M.find_signals({"A": -0.05, "B": -0.05, "C": -0.05, "X": 0.05, "Y": -0.16}, 0.10)
        self.assertEqual(sorted((s, side) for s, side, _, _ in sigs), [("X", "LONG"), ("Y", "SHORT")])

    def test_bars_and_r15(self):
        bs = M.bars_for(bars(100, 112), CLOSE)
        self.assertEqual(len(bs), 4)
        self.assertAlmostEqual(M.r15(bs), 0.12)
        self.assertIsNone(M.bars_for(bars(100, 112)[1:], CLOSE))          # a candle missing

    def test_stop_cap_floor(self):
        self.assertEqual(M.stop_for("LONG", 100, 97, 0.05, 0.003)[2], "3 candles")
        s, pct, basis = M.stop_for("LONG", 100, 90, 0.05, 0.003)
        self.assertAlmostEqual(s, 95.0)
        self.assertIn("capped", basis)
        s, pct, basis = M.stop_for("SHORT", 100, 100.1, 0.05, 0.003)
        self.assertAlmostEqual(s, 100.3)
        self.assertIn("floored", basis)
        s, _, _ = M.stop_for("SHORT", 100, 108, 0.05, 0.003)
        self.assertAlmostEqual(s, 105.0)

    def test_loss_never_above_margin(self):
        g, f, net = M.pnl("LONG", 100, 50, 10, C["taker_fee"], margin=200)
        self.assertEqual(net, -200)

    def test_universe_top_and_exclusions(self):
        b = FakeBot()
        b.data.info = [("BTCUSDT", "COIN"), ("USDCUSDT", "COIN"), ("BTCDOMUSDT", "INDEX"), ("PAXGUSDT", "COIN"),
                       ("XAUUSDT", "COMMODITY"), ("ETHUSDT", "COIN")]
        m = M.Momentum(b, dict(C))
        m.load_info()
        self.assertEqual(sorted(m.prod), ["BTCUSDT", "ETHUSDT"])
        ms = M.month_start(CLOSE)
        days = {"A": {ms - 86400: 5.0, ms - 40 * 86400: 999.0}, "B": {ms - 86400: 7.0}, "C": {ms: 100.0}}
        self.assertEqual(M.top_by_volume(days, ms, 2, 30), ["B", "A"])

    def test_week_start(self):
        ws = M.week_start(CLOSE)                                         # Wed 16 Dec 2026 13:30 IST
        self.assertEqual(ws.strftime("%a %Y-%m-%d %H:%M"), "Mon 2026-12-14 09:00")


class Flow(unittest.TestCase):
    def test_long_entry_then_time_exit(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 3, CLOSE)
        self.assertEqual(len(m.st["pos"]), 1)
        p = m.st["pos"][0]
        self.assertEqual((p["symbol"], p["side"]), ("UPUSDT", "LONG"))
        self.assertAlmostEqual(p["entry"], 112.01)                       # the best ask
        self.assertLessEqual(p["entry"], 112.0 * 1.001)
        self.assertAlmostEqual(p["stop"], 106.4, places=2)               # the 3-candle low 99.8 -> capped at 5%
        self.assertAlmostEqual(p["margin"], 250.0, delta=0.2)
        cand = rows(m, "candidates.csv")
        self.assertEqual((cand[0]["symbol"], cand[0]["taken"]), ("UPUSDT", "yes"))
        for k in ("r15_pct", "market_pct", "rel_pct", "stop_pct", "qvol_24h"):
            self.assertNotEqual(cand[0][k], "")
        b.px = {"UPUSDT": 113.0}
        m.check_exits(p["entry_ts"] + 1800)
        self.assertEqual(len(m.st["pos"]), 1)
        b.data.books["UPUSDT"] = deep_book(113.0)
        m.check_exits(p["entry_ts"] + 3600)
        self.assertEqual(m.st["pos"], [])
        t = rows(m, "trades.csv")[0]
        self.assertEqual(t["exit_reason"], "TIME EXIT (60 min)")
        self.assertAlmostEqual(float(t["exit"]), 112.99)
        self.assertGreater(float(t["net_pnl"]), 0)
        self.assertAlmostEqual(float(t["entry_vs_signal_pct"]), 0.01 / 112 * 100, places=4)
        self.assertEqual(b.state["books"][M.BOOK]["trades"], 1)
        with open(b.trades_file) as fh:
            main = list(csv.DictReader(fh))
        self.assertEqual(main[0]["strategy"], M.BOOK)
        self.assertNotEqual(main[0]["exit_trigger_slip_pct"], "")
        self.assertEqual([e for e, _ in b.events], ["MOM_ENTRY", "MOM_EXIT"])

    def test_short_stop_exit(self):
        b, m = make(movers={"DNUSDT": (88.0, 100.5, 87.5)})
        m.check(CLOSE + 3, CLOSE)
        p = m.st["pos"][0]
        self.assertEqual(p["side"], "SHORT")
        self.assertAlmostEqual(p["stop"], round(p["entry"] * 1.05, 2), places=2)   # high 100.5 -> capped at 5%
        b.px = {"DNUSDT": p["stop"] + 0.01}
        b.data.books["DNUSDT"] = deep_book(p["stop"] + 0.01)
        bal0 = b.state["books"][M.BOOK]["balance"]
        m.check_exits(p["entry_ts"] + 60)
        t = rows(m, "trades.csv")[0]
        self.assertEqual(t["exit_reason"], "STOP")
        self.assertLess(float(t["net_pnl"]), 0)
        self.assertGreater(float(t["exit_vs_trigger_pct"]), 0)            # bought back above the stop
        self.assertAlmostEqual(b.state["books"][M.BOOK]["balance"], bal0 + float(t["net_pnl"]), places=3)

    def test_price_ran_beyond_cap(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        b.data.books["UPUSDT"] = deep_book(112.5)                          # ask 112.51 > cap 112.11
        m.check(CLOSE + 3, CLOSE)
        self.assertEqual(m.st["pos"], [])
        self.assertIn("price ran", rows(m, "candidates.csv")[0]["reason"])

    def test_slots_held_coin_and_volume_order(self):
        movers = {f"M{i}USDT": (115.0, 115.5, 99.0) for i in range(6)}
        b, m = make(movers=movers)
        for i, s in enumerate(movers):
            b.data.qv[s] = 1e9 - i * 1e7
        m.load_qvol()
        m.check(CLOSE + 3, CLOSE)
        self.assertEqual([p["symbol"] for p in m.st["pos"]], ["M0USDT", "M1USDT", "M2USDT", "M3USDT"])
        reasons = {r["symbol"]: r["reason"] for r in rows(m, "candidates.csv")}
        self.assertIn("no free slot", reasons["M4USDT"])
        m.st["pos"].pop()                                                  # a slot frees, M0 signals again
        self.assertEqual(m.enter({"symbol": "M0USDT", "side": "LONG", "close": 115.0, "r15": .15, "market": 0,
                                  "rel": .15, "cstop": 110, "qvol": 1, "candle": CLOSE}, CLOSE + 4),
                         "already open in this coin")

    def test_partial_fill_on_a_thin_book(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        b.data.books["UPUSDT"] = deep_book(112.0, qty=0.5)                 # 0.5 a level: impact limit binds
        m.check(CLOSE + 3, CLOSE)
        p = m.st["pos"][0]
        self.assertLess(p["qty"], p["qty_target"])
        self.assertLess(p["margin"], 250)
        self.assertEqual(rows(m, "candidates.csv")[0]["taken"], "yes")

    def test_late_and_too_few_priced(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 90, CLOSE)
        self.assertEqual(m.st["pos"], [])
        self.assertIn("late", m.st["last_check"]["note"])
        b2, m2 = make(n=10, movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m2.check(CLOSE + 3, CLOSE)
        self.assertIn("only", m2.st["last_check"]["note"])

    def test_tick_checks_each_close_once(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m._t.update(info=CLOSE * 2, qv=CLOSE * 2)
        m.st["week_sent"] = M.week_start(CLOSE).strftime("%Y-%m-%d")
        m.tick(CLOSE + 1)                                                  # before the 3 s delay
        self.assertEqual(m.st["done"], 0)
        m.tick(CLOSE + 3)
        m.tick(CLOSE + 10)
        self.assertEqual(m.st["done"], CLOSE)
        self.assertEqual(len(rows(m, "checks.csv")), 1)

    def test_funding_while_open(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        nft = (CLOSE + 1200) * 1000
        b.data.nft["UPUSDT"] = nft
        m.check(CLOSE + 3, CLOSE)
        p = m.st["pos"][0]
        b.data.fr["UPUSDT"] = (nft, 0.001, 112.0)
        b.px = {"UPUSDT": 112.0}
        bal0 = b.state["books"][M.BOOK]["balance"]
        m.check_exits(CLOSE + 1300)
        self.assertAlmostEqual(p["funding"], 0.001 * p["qty"] * 112.0)    # a long pays a positive rate
        self.assertAlmostEqual(b.state["books"][M.BOOK]["balance"], bal0 - p["funding"])

    def test_restart_keeps_the_trade(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 3, CLOSE)
        import json
        st = json.loads(json.dumps(b.state))
        b2 = FakeBot(st, b.cfg["data_dir"])
        b2.data = b.data
        m2 = M.Momentum(b2, dict(C))
        self.assertEqual(len(m2.st["pos"]), 1)
        b2.px = {"UPUSDT": 50.0}                                           # far through the stop
        b2.data.books["UPUSDT"] = deep_book(50.0)
        m2.check_exits(CLOSE + 100)
        t = rows(m2, "trades.csv")[0]
        self.assertEqual(t["exit_reason"], "STOP")
        self.assertGreaterEqual(float(t["net_pnl"]), -float(t["margin"]) - 0.01)

    def test_weekly_summary(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 3, CLOSE)
        p = m.st["pos"][0]
        b.px = {"UPUSDT": 113.0}
        m.check_exits(p["entry_ts"] + 3600)
        exit_ts = p["entry_ts"] + 3600
        m.st["week_sent"] = None
        m.weekly(exit_ts)                                                  # first start: no report
        self.assertFalse([s for s in b.sent if "week" in s])
        m.weekly(exit_ts + 7 * 86400)
        msg = [s for s in b.sent if "week" in s][0]
        self.assertIn("1 trades", msg)
        self.assertIn("Round trip", msg)

    def test_mmclose(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 3, CLOSE)
        b.px = {"UPUSDT": 112.0}
        self.assertIn("closed", m.command("/mmclose UP"))
        self.assertEqual(m.st["pos"], [])


if __name__ == "__main__":
    unittest.main()

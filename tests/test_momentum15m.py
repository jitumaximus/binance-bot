"""30 Dec 2026: MOMENTUM 15M LONG / SHORT (momentum15m.py). The shared signal (r15 / median / rel), each side to its own
book, market entry walked through the depth, 5% margin x 5x, slots per book, no cooldown, 30-day volume order, the
stop (3 candles, 0.3-5%), breakeven at +8% (once, never loosened), the 15% trail, the 72 h exit, liquidation, fills
never better than the stop level, funding at every settlement, the logs, Telegram tags, /mmclose, and
tools/mom15_split.py (v1 closed at market, archived, renamed). No network."""
import csv
import json
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import momentum15m as M  # noqa: E402
from test_momentum15m_v1 import FakeBot, FakeData, bars, deep_book, CLOSE  # noqa: E402

C = M.load_cfg({})


def make(n=60, movers=None, qv=None):
    """n flat coins (+0.1% in 15 min) + movers {sym: (last close, hi, lo)}; universe = all of them"""
    b = FakeBot()
    syms = [f"C{i:02d}USDT" for i in range(n)]
    for s in syms:
        b.data.kl[s] = bars(100.0, 100.1)
        b.data.books[s] = deep_book(100.1)
    for s, (c, hi, lo) in (movers or {}).items():
        b.data.kl[s] = bars(100.0, c, hi, lo)
        b.data.books[s] = deep_book(c)
        syms.append(s)
    b.data.info = [(s, "COIN") for s in syms]
    m = M.Momentum(b, dict(C))
    m.sleep = lambda s: None
    m.load_info()
    q = {s: 1e8 for s in syms}
    q.update(qv or {})
    m.st["universe"] = {"month": "2026-12", "symbols": syms, "qvol30": q}
    m.ensure_books()
    return b, m


def rows(m, name):
    with open(os.path.join(m.dir, name), newline="") as fh:
        return list(csv.DictReader(fh))


def bal(b, name):
    return b.state["books"][name]["balance"]


class Rules(unittest.TestCase):
    def test_defaults(self):
        self.assertEqual((C["margin_frac"], C["leverage"], C["max_open"], C["hold_s"]), (0.05, 5, 4, 72 * 3600))
        self.assertEqual((C["be_at"], C["be_lock"], C["trail"], C["stop_cap"], C["stop_floor"]),
                         (0.08, 0.002, 0.15, 0.05, 0.003))
        self.assertLessEqual(C["price_every_s"], 15)

    def test_universe_average_30d_quote_volume(self):
        ms = M.month_start(CLOSE)
        days = {"A": {ms - 86400: 5.0, ms - 2 * 86400: 7.0, ms - 40 * 86400: 999.0}, "B": {ms - 86400: 7.0},
                "C": {ms: 100.0}}
        self.assertEqual(M.avg_volumes(days, ms, 30), {"A": 6.0, "B": 7.0})
        self.assertEqual(M.top_by_volume(days, ms, 2, 30), ["B", "A"])

    def test_breakeven_once_never_loosened_and_trail(self):
        p = {"side": "LONG", "entry": 100.0, "stop": 95.0, "best": 100.0, "be_at": None}
        self.assertFalse(M.update_stops(p, 107.9, C, 1))
        self.assertEqual((p["active_kind"], p["stop"]), ("STOP", 95.0))
        self.assertTrue(M.update_stops(p, 108.0, C, 2))                   # +8%: stop -> entry +0.2%
        self.assertAlmostEqual(p["stop"], 100.2)
        self.assertEqual(p["active_kind"], "BREAKEVEN")
        self.assertFalse(M.update_stops(p, 101.0, C, 3))                  # once only, stop stays
        self.assertAlmostEqual(p["stop"], 100.2)
        M.update_stops(p, 130.0, C, 4)                                    # trail 130 x 0.85 = 110.5 > 100.2
        self.assertAlmostEqual(p["trail"], 110.5)
        self.assertEqual((p["active_kind"], round(p["active"], 4)), ("TRAIL", 110.5))
        M.update_stops(p, 120.0, C, 5)                                    # the best never falls back
        self.assertAlmostEqual(p["active"], 110.5)
        s = {"side": "SHORT", "entry": 100.0, "stop": 105.0, "best": 100.0, "be_at": None}
        self.assertTrue(M.update_stops(s, 92.0, C, 1))
        self.assertAlmostEqual(s["stop"], 99.8)
        M.update_stops(s, 80.0, C, 2)                                     # 80 x 1.15 = 92 < 99.8
        self.assertEqual((s["active_kind"], round(s["active"], 4)), ("TRAIL", 92.0))

    def test_breakeven_never_loosens_a_tighter_stop(self):
        p = {"side": "LONG", "entry": 100.0, "stop": 101.0, "best": 100.0, "be_at": None}
        M.update_stops(p, 109.0, C, 1)
        self.assertEqual(p["stop"], 101.0)

    def test_liquidation_price_and_hit(self):
        liq = M.R.liq_price("long", 100.0, 5, 0.005)
        self.assertAlmostEqual(liq, 80.0 / 0.995)
        self.assertTrue(M.liq_hit("LONG", 80.0, liq))
        self.assertFalse(M.liq_hit("SHORT", 110.0, M.R.liq_price("short", 100.0, 5, 0.005)))


class Flow(unittest.TestCase):
    def test_sides_go_to_their_books_sized_5pct_at_market(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0), "DNUSDT": (88.0, 100.5, 87.5)})
        m.check(CLOSE + 3, CLOSE)
        self.assertEqual(sorted((p["book"], p["symbol"], p["side"]) for p in m.st["pos"]),
                         [(M.BOOK_LONG, "UPUSDT", "LONG"), (M.BOOK_SHORT, "DNUSDT", "SHORT")])
        up = [p for p in m.st["pos"] if p["symbol"] == "UPUSDT"][0]
        self.assertAlmostEqual(up["entry"], 112.01)                       # the best ask, at market
        self.assertAlmostEqual(up["margin"], 50.0, delta=0.2)              # 5% of $1,000
        self.assertAlmostEqual(up["notional"], 250.0, delta=1)            # x 5
        self.assertAlmostEqual(up["init_stop"], 106.4, places=2)          # 3-candle low 99.8 -> capped at 5%
        self.assertEqual(up["exit_by"] - up["entry_ts"], 72 * 3600)
        self.assertTrue(any(s.startswith("[MOM LONG]") for s in b.sent))
        self.assertTrue(any(s.startswith("[MOM SHORT]") for s in b.sent))
        cand = rows(m, "candidates.csv")
        self.assertEqual({r["book"] for r in cand}, {M.BOOK_LONG, M.BOOK_SHORT})

    def test_market_entry_even_after_the_price_ran(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        b.data.books["UPUSDT"] = deep_book(113.0)                          # v1's 0.1% cap would have skipped it
        m.check(CLOSE + 3, CLOSE)
        self.assertAlmostEqual(m.st["pos"][0]["entry"], 113.01)

    def test_slots_per_book_volume_order_no_cooldown(self):
        movers = {f"M{i}USDT": (115.0, 115.5, 99.0) for i in range(6)}
        movers.update({f"S{i}USDT": (85.0, 100.5, 84.5) for i in range(2)})
        qv = {s: 1e9 - i * 1e7 for i, s in enumerate(movers)}
        b, m = make(movers=movers, qv=qv)
        m.check(CLOSE + 3, CLOSE)
        self.assertEqual([p["symbol"] for p in m.pos_of(M.BOOK_LONG)], ["M0USDT", "M1USDT", "M2USDT", "M3USDT"])
        self.assertEqual(len(m.pos_of(M.BOOK_SHORT)), 2)                   # the long book's 4 don't block it
        reasons = {r["symbol"]: r["reason"] for r in rows(m, "candidates.csv")}
        self.assertIn("no free slot", reasons["M4USDT"])
        x = {"book": M.BOOK_LONG, "symbol": "M0USDT", "side": "LONG", "close": 115.0, "r15": .15, "market": 0,
             "rel": .15, "cstop": 110, "qvol": 1, "candle": CLOSE}
        p0 = m.pos_of(M.BOOK_LONG)[0]
        m.close(p0, CLOSE + 10, "MANUAL", 115.0)
        self.assertEqual(m.enter(dict(x), CLOSE + 11), "")                # re-entered at once, no cooldown
        self.assertEqual(m.enter(dict(x), CLOSE + 12), "already open in this coin")

    def test_coin_held_by_the_other_book_is_skipped_no_slot_used(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 3, CLOSE)
        self.assertEqual([p["book"] for p in m.st["pos"]], [M.BOOK_LONG])
        held = m.st["pos"][0]
        # next candle: UP crashes (short signal) while the long is open, DN also signals short
        b.data.kl["UPUSDT"] = bars(112.0, 98.0, 112.5, 97.5)
        b.data.books["UPUSDT"] = deep_book(98.0)
        b.data.kl["DNUSDT"] = bars(100.0, 88.0, 100.5, 87.5)
        b.data.books["DNUSDT"] = deep_book(88.0)
        b.data.info.append(("DNUSDT", "COIN"))
        m.load_info()
        m.st["universe"]["symbols"].append("DNUSDT")
        m.st["universe"]["qvol30"].update({"UPUSDT": 2e9, "DNUSDT": 1e7})   # UP ranks first
        m.c["max_open"] = 1                                                # one short slot: DN must still get it
        b.sent.clear()
        m.check(CLOSE + 303, CLOSE + 300)
        self.assertEqual(sorted((p["book"], p["symbol"]) for p in m.st["pos"]),
                         [(M.BOOK_LONG, "UPUSDT"), (M.BOOK_SHORT, "DNUSDT")])
        self.assertIs(m.st["pos"][0], held)                                # the long is untouched
        sk = [kw for e, kw in b.events if e == "MOM_SKIP"]
        self.assertEqual(len(sk), 1)
        self.assertEqual((sk[0]["book"], sk[0]["symbol"], sk[0]["side"], sk[0]["reason"], sk[0]["other_book"]),
                         (M.BOOK_SHORT, "UPUSDT", "short", M.HELD, M.BOOK_LONG))
        self.assertLess(sk[0]["rel_pct"], -10)
        self.assertTrue(sk[0]["other_entry_ist"])
        self.assertFalse(any("UPUSDT" in t and "SHORT" in t for t in b.sent))     # no Telegram for a skip
        r = {(x["book"], x["symbol"]): x["reason"] for x in rows(m, "candidates.csv")}
        self.assertEqual(r[(M.BOOK_SHORT, "UPUSDT")], M.HELD)
        lines = m.report_lines()
        self.assertIn("skipped 1", lines[1])
        self.assertIn("skipped 0", lines[0])
        day = M.datetime.now(M.NY).strftime("%Y-%m-%d")
        self.assertIn("skipped 1", m.report_lines(day)[1])
        m.st["day_sent"] = "2000-01-01"                                    # the date changes: summary of that day
        m.st["skips"]["2000-01-01"] = {M.BOOK_SHORT: 2}
        m.daily(M.time.time())
        msg = b.sent[-1]
        self.assertTrue(msg.startswith("MOMENTUM 15M day summary 2000-01-01"))
        self.assertIn("[MOM SHORT] MOMENTUM 15M SHORT: 0 trades | P&L $+0.00", msg)
        self.assertIn("skipped 2 (coin held by the other book)", msg)
        self.assertEqual(m.st["day_sent"], day)
        # once the long is closed the coin is free at once
        m.close(held, CLOSE + 400, "MANUAL", 98.0)
        x = {"book": M.BOOK_SHORT, "symbol": "UPUSDT", "side": "SHORT", "close": 98.0, "r15": -.13, "market": 0,
             "rel": -.13, "cstop": 112.5, "qvol": 1, "candle": CLOSE}
        m.c["max_open"] = 4
        self.assertEqual(m.enter(dict(x), CLOSE + 401), "")

    def test_both_sides_same_candle_take_neither(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        orig = M.find_signals
        M.find_signals = lambda r, th: (lambda mk, sg: (mk, sg + [(s, "SHORT", x, rel) for s, _, x, rel in sg]))(*orig(r, th))
        try:
            m.check(CLOSE + 3, CLOSE)
        finally:
            M.find_signals = orig
        self.assertEqual(m.st["pos"], [])
        self.assertEqual([kw["reason"] for e, kw in b.events if e == "MOM_SKIP"], [M.BOTH, M.BOTH])

    def test_stop_fill_never_better_than_the_level(self):
        b, m = make(movers={"DNUSDT": (88.0, 100.5, 87.5)})
        m.check(CLOSE + 3, CLOSE)
        p = m.st["pos"][0]
        stop = p["init_stop"]
        b.px = {"DNUSDT": stop}
        b.data.books["DNUSDT"] = deep_book(stop - 1.0)                     # the asks look better than the stop
        b0 = bal(b, M.BOOK_SHORT)
        m.check_exits(p["entry_ts"] + 60)
        t = rows(m, "short/trades.csv")[0]
        self.assertEqual(t["exit_reason"], "STOP")
        self.assertAlmostEqual(float(t["exit"]), stop)
        self.assertAlmostEqual(bal(b, M.BOOK_SHORT), b0 + float(t["net_pnl"]), places=3)

    def test_stop_fill_walks_a_worse_book(self):
        b, m = make(movers={"DNUSDT": (88.0, 100.5, 87.5)})
        m.check(CLOSE + 3, CLOSE)
        p = m.st["pos"][0]
        b.px = {"DNUSDT": p["init_stop"] + 0.5}                            # gapped past the stop
        b.data.books["DNUSDT"] = deep_book(p["init_stop"] + 0.5)
        m.check_exits(p["entry_ts"] + 60)
        t = rows(m, "short/trades.csv")[0]
        self.assertAlmostEqual(float(t["exit"]), round(p["init_stop"] + 0.51, 2))
        self.assertGreater(float(t["exit_vs_ref_pct"]), 0)

    def test_breakeven_then_trail_exit_with_messages(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 3, CLOSE)
        p = m.st["pos"][0]
        e = p["entry"]
        b.px = {"UPUSDT": e * 1.09}
        m.check_exits(p["entry_ts"] + 600)
        self.assertTrue(p["be_at"])
        self.assertAlmostEqual(p["stop"], e * 1.002)
        self.assertTrue(any("stop moved to breakeven" in s and s.startswith("[MOM LONG]") for s in b.sent))
        self.assertIn("MOM_BE", [x for x, _ in b.events])
        b.px = {"UPUSDT": e * 1.40}
        m.check_exits(p["entry_ts"] + 1200)
        trail = e * 1.40 * 0.85
        b.px = {"UPUSDT": trail - 0.05}
        b.data.books["UPUSDT"] = deep_book(trail - 0.05)
        m.check_exits(p["entry_ts"] + 1800)
        t = rows(m, "long/trades.csv")[0]
        self.assertEqual(t["exit_reason"], "TRAIL")
        self.assertNotEqual(t["be_armed_ist"], "")
        self.assertAlmostEqual(float(t["best_pct"]), 40.0, places=2)
        self.assertGreater(float(t["net_pnl"]), 0)
        with open(b.trades_file) as fh:
            main = list(csv.DictReader(fh))
        self.assertEqual((main[0]["strategy"], main[0]["exit_reason"]), (M.BOOK_LONG, "TRAIL"))

    def test_breakeven_exit(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 3, CLOSE)
        p = m.st["pos"][0]
        e = p["entry"]
        b.px = {"UPUSDT": e * 1.085}
        m.check_exits(p["entry_ts"] + 60)
        b.px = {"UPUSDT": e * 1.001}
        b.data.books["UPUSDT"] = deep_book(e * 1.001)
        m.check_exits(p["entry_ts"] + 120)
        self.assertEqual(rows(m, "long/trades.csv")[0]["exit_reason"], "BREAKEVEN")

    def test_time_exit_after_72h(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 3, CLOSE)
        p = m.st["pos"][0]
        b.px = {"UPUSDT": 113.0}
        m.check_exits(p["entry_ts"] + 71 * 3600)
        self.assertEqual(len(m.st["pos"]), 1)
        b.data.books["UPUSDT"] = deep_book(113.0)
        m.check_exits(p["entry_ts"] + 72 * 3600)
        t = rows(m, "long/trades.csv")[0]
        self.assertEqual(t["exit_reason"], "TIME")
        self.assertAlmostEqual(float(t["exit"]), 112.99)
        self.assertAlmostEqual(float(t["hold_h"]), 72.0, places=1)

    def test_liquidated_loses_the_margin(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 3, CLOSE)
        p = m.st["pos"][0]
        b0 = bal(b, M.BOOK_LONG)
        b.px = {"UPUSDT": 50.0}                                            # gapped through the stop and liq
        b.data.books["UPUSDT"] = deep_book(50.0)
        m.check_exits(p["entry_ts"] + 60)
        t = rows(m, "long/trades.csv")[0]
        self.assertEqual(t["exit_reason"], "LIQUIDATED")
        self.assertAlmostEqual(float(t["net_pnl"]), -p["margin"], places=3)
        self.assertAlmostEqual(bal(b, M.BOOK_LONG), b0 - p["margin"], places=3)

    def test_funding_every_settlement(self):
        b, m = make(movers={"DNUSDT": (88.0, 100.5, 87.5)})
        m.check(CLOSE + 3, CLOSE)
        p = m.st["pos"][0]
        t0 = int(p["entry_ts"] * 1000)
        p["nft"] = t0 + 3600_000
        recs = [{"fundingTime": t0 + 3600_000, "fundingRate": "-0.001", "markPrice": "88"},
                {"fundingTime": t0 + 7200_000, "fundingRate": "0.0005", "markPrice": "88"}]
        data = b.data

        def req(method, path, params=None):
            if path == "/fapi/v1/fundingRate":
                return [r for r in recs if params["startTime"] <= r["fundingTime"] <= params["endTime"]]
            if path == "/fapi/v1/premiumIndex":
                return {"nextFundingTime": t0 + 10 * 3600_000}
            return FakeData.request(data, method, path, params)
        data.request = req
        b.px = {"DNUSDT": 88.0}
        b0 = bal(b, M.BOOK_SHORT)
        m.check_exits(p["entry_ts"] + 7300)                               # both settlements, one call
        q = p["qty"]
        paid = 0.001 * q * 88 - 0.0005 * q * 88                           # a short pays a negative rate
        self.assertAlmostEqual(p["funding"], paid)
        self.assertEqual(p["n_funding"], 2)
        self.assertEqual(p["nft"], t0 + 10 * 3600_000)
        self.assertAlmostEqual(bal(b, M.BOOK_SHORT), b0 - paid)
        p["f_try"] = 0
        m.check_exits(p["entry_ts"] + 7400)                               # not counted twice
        self.assertEqual(p["n_funding"], 2)
        data.books["DNUSDT"] = deep_book(88.0)
        b1 = bal(b, M.BOOK_SHORT)
        m.command("/mmclose DN short")
        t = rows(m, "short/trades.csv")[0]
        self.assertAlmostEqual(float(t["funding_usd"]), paid, places=5)
        self.assertEqual(t["funding_settlements"], "2")
        self.assertEqual(t["exit_reason"], "MANUAL")
        self.assertAlmostEqual(bal(b, M.BOOK_SHORT), b1 + float(t["net_pnl"]) + paid, places=3)

    def test_restart_keeps_the_trade(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 3, CLOSE)
        st = json.loads(json.dumps(b.state))
        b2 = FakeBot(st, b.cfg["data_dir"])
        b2.data = b.data
        m2 = M.Momentum(b2, dict(C))
        self.assertEqual(len(m2.pos_of(M.BOOK_LONG)), 1)

    def test_v1_state_is_kept_aside(self):
        b = FakeBot({"books": {}, "mom15": {"pos": [], "done": 5}})
        M.Momentum(b, dict(C))
        self.assertEqual(b.state["mom15_v1"], {"pos": [], "done": 5})
        self.assertEqual(b.state["mom15"]["version"], 2)

    def test_mmclose_by_book(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0), "DNUSDT": (88.0, 100.5, 87.5)})
        m.check(CLOSE + 3, CLOSE)
        b.px = {"UPUSDT": 112.0, "DNUSDT": 88.0}
        self.assertIn("no open position", m.command("/mmclose UP short"))
        self.assertIn("[MOM LONG] UPUSDT closed", m.command("/mmclose UP long"))
        self.assertIn("[MOM SHORT] DNUSDT closed", m.command("/mmclose all"))
        self.assertEqual(m.st["pos"], [])

    def test_weekly_and_stats(self):
        b, m = make(movers={"UPUSDT": (112.0, 112.5, 99.0)})
        m.check(CLOSE + 3, CLOSE)
        b.px = {"UPUSDT": 113.0}
        m.command("/mmclose UP")
        exit_ts = __import__("time").time()
        m.st["week_sent"] = None
        m.weekly(exit_ts)
        m.weekly(exit_ts + 7 * 86400)
        msg = [s for s in b.sent if "week" in s][0]
        self.assertIn("[MOM LONG]: 1 trades", msg)
        self.assertIn("[MOM SHORT]: no trades", msg)
        s = M.book_stats(rows(m, "long/trades.csv"), 1000.0)
        self.assertEqual(s["trades"], 1)


class Split(unittest.TestCase):
    def test_split_closes_archives_renames(self):
        import mom15_split as S
        import momentum15m_v1 as V1
        b = FakeBot()
        d = b.cfg["data_dir"]
        b.data.info = [("UPUSDT", "COIN")] + [(f"C{i:02d}USDT", "COIN") for i in range(60)]
        for i in range(60):
            b.data.kl[f"C{i:02d}USDT"] = bars(100.0, 100.1)
            b.data.books[f"C{i:02d}USDT"] = deep_book(100.1)
        b.data.kl["UPUSDT"] = bars(100.0, 112.0, 112.5, 99.0)
        b.data.books["UPUSDT"] = deep_book(112.0)
        v1 = V1.Momentum(b, V1.load_cfg({}))
        v1.sleep = lambda s: None
        v1.load_info()
        v1.st["universe"] = {"month": "2026-12", "symbols": sorted(b.data.kl)}
        v1.ensure_books()
        v1.check(CLOSE + 3, CLOSE)
        self.assertEqual(len(v1.st["pos"]), 1)
        old_bal = b.state["books"]["MOMENTUM 15M"]["balance"]
        with open(os.path.join(d, "state.json"), "w") as fh:
            json.dump(b.state, fh)
        with open(os.path.join(d, "events.jsonl"), "w") as fh:
            fh.write("")
        with open(b.trades_file, newline="") as fh:
            head = next(csv.reader(fh))
        with open(b.trades_file, "a", newline="") as fh:                  # an older v1 row + another book's
            for name in ("MOMENTUM 15M", "4H BREADTH BREAKOUT"):
                r = {"symbol": "XUSDT", "net_pnl_usd": "1", "net_pnl_inr": "85", "strategy": name,
                     "strategy_name": name}
                csv.writer(fh).writerow([r.get(k, "") for k in head])
        data = b.data
        data.request = lambda method, path, params=None: (
            [{"symbol": "UPUSDT", "price": "113"}] if path == "/fapi/v1/ticker/price"
            else FakeData.request(data, method, path, params))
        data.books["UPUSDT"] = deep_book(113.0)
        arch, bk, closed, n, sent = S.split(d, data)
        self.assertEqual([c[0] for c in closed], ["UPUSDT"])
        with open(os.path.join(d, "state.json")) as fh:
            st = json.load(fh)
        self.assertNotIn("MOMENTUM 15M", st["books"])
        v = st["books"][S.NEW]
        self.assertTrue(v["retired_at"])
        self.assertAlmostEqual(v["balance"], old_bal + closed[0][2], places=4)
        self.assertEqual(st["mom15_v1"]["pos"], [])
        self.assertNotIn("mom15", st)
        self.assertIn("MOMENTUM 15M LONG and MOMENTUM 15M SHORT", st["announce"])
        self.assertIn("MANUAL CLOSE (reset)", st["announce"])
        with open(b.trades_file, newline="") as fh:
            tr = list(csv.DictReader(fh))
        self.assertEqual([r["strategy"] for r in tr], [S.NEW, "4H BREADTH BREAKOUT", S.NEW])
        self.assertEqual(tr[-1]["exit_reason"], "MANUAL CLOSE (reset)")
        self.assertEqual(n, 2)
        for f in ("state.json", "trades.csv", "book.json", "mom15/trades.csv"):
            self.assertTrue(os.path.exists(os.path.join(arch, f)), f)
        with open(os.path.join(d, "events.jsonl")) as fh:
            ev = [json.loads(x) for x in fh]
        self.assertEqual((ev[-1]["event"], ev[-1]["reason"]), ("MOM_EXIT", "MANUAL CLOSE (reset)"))
        b2 = FakeBot(st, d)                                               # the bot's next start: the two new books
        m = M.Momentum(b2, dict(C))
        m.ensure_books()
        self.assertEqual([b2.state["books"][x]["balance"] for x in M.BOOKS], [1000.0, 1000.0])
        with self.assertRaises(SystemExit):                               # not twice
            S.split(d, data)


if __name__ == "__main__":
    unittest.main()

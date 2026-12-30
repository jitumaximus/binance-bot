#!/usr/bin/env python3
"""30 Dec 2026: MOMENTUM 15M -> MOMENTUM 15M LONG + MOMENTUM 15M SHORT. Run with the binance-bot service STOPPED:

  venv/bin/python tools/mom15_split.py --dir ~/binance-bot --yes

1. Closes every open MOMENTUM 15M (v1) paper trade at market, the v1 way (momentum15m_v1.py: the order walks the live
   depth, fees, its funding), reason "MANUAL CLOSE (reset)": its rows in data/mom15/trades.csv and trades.csv, a
   MOM_EXIT event. Public Binance endpoints only, no key.
2. Archives trades.csv, events.jsonl, candidates.csv, state.json and data/mom15/ into
   data/archive/<IST date>_momentum15m_v1/ (tools/retire_book.py, copies) and stamps the book retired.
3. Renames the book "MOMENTUM 15M" -> "MOMENTUM 15M v1 (60-min exit)" in state.json books and in trades.csv's
   strategy / strategy_name columns (its balance curve and trades stay its own), and moves state.json "mom15" to
   "mom15_v1". At its next start the bot (momentum15m.py) creates MOMENTUM 15M LONG and SHORT at $1,000 each.
4. Sets state "announce": one Telegram message at the next start (the closes and the new books).
"""
import argparse
import csv
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))
import retire_book  # noqa: E402

IST = ZoneInfo("Asia/Kolkata")
OLD = "MOMENTUM 15M"
NEW = "MOMENTUM 15M v1 (60-min exit)"
REASON = "MANUAL CLOSE (reset)"


class Shim:
    """just what momentum15m_v1.Momentum.close() needs from the bot"""

    def __init__(self, d, state, data, usd_inr):
        self.cfg = {"data_dir": d}
        self.state, self.data, self.usd_inr = state, data, usd_inr
        self.events_file = os.path.join(d, "events.jsonl")
        self.trades_file = os.path.join(d, "trades.csv")
        self.sent = []
        self.tg = self

    def send(self, text):
        self.sent.append(text)

    def event(self, typ, **kw):
        rec = {"ts": datetime.now(IST).isoformat(timespec="seconds"), "event": typ, **kw}
        with open(self.events_file, "a") as fh:
            fh.write(json.dumps(rec) + "\n")

    def inr(self, usd):
        return usd * self.usd_inr

    def save_state(self):
        pass

    def all_prices(self, max_age=2.0):
        d = self.data.request("GET", "/fapi/v1/ticker/price")
        return {x["symbol"]: float(x.get("price") or 0) for x in d or [] if isinstance(x, dict)}

    @staticmethod
    def new_book(balance):
        return {"start": balance, "balance": balance, "open_trade": None, "day": {}, "month": {}, "trades": 0,
                "wins": 0}


def usd_inr_rate(tp, default=85.0):
    """the bot's USD/INR rate, read back from trades.csv (net_pnl_inr / net_pnl_usd) so .env is never opened"""
    try:
        with open(tp, newline="") as fh:
            for r in reversed(list(csv.DictReader(fh))):
                u, i = float(r.get("net_pnl_usd") or 0), float(r.get("net_pnl_inr") or 0)
                if abs(u) > 0.01:
                    return round(i / u, 4)
    except (FileNotFoundError, ValueError):
        pass
    return default


def close_open(d, state, data):
    """close the v1 trades at market (momentum15m_v1). Returns [(symbol, side, net)] and the Telegram texts."""
    import momentum15m_v1 as V1
    pos = list((state.get("mom15") or {}).get("pos") or [])
    if not pos:
        return [], []
    bot = Shim(d, state, data, usd_inr_rate(os.path.join(d, "trades.csv")))
    m = V1.Momentum(bot)
    now = time.time()
    px_all = bot.all_prices()
    out = []
    for p in list(m.st["pos"]):
        px = px_all.get(p["symbol"]) or p.get("last") or p["entry"]
        net = m.close(p, now, REASON, px, trigger=px)
        out.append((p["symbol"], p["side"], net))
    return out, bot.sent


def rename_rows(tp, old, new):
    """trades.csv: strategy / strategy_name old -> new. Returns the rows renamed."""
    if not os.path.exists(tp):
        return 0
    with open(tp, newline="") as fh:
        rows = list(csv.reader(fh))
    if not rows:
        return 0
    ks = [rows[0].index(c) for c in ("strategy", "strategy_name") if c in rows[0]]
    n = 0
    for r in rows[1:]:
        hit = False
        for k in ks:
            if len(r) > k and r[k] == old:
                r[k] = new
                hit = True
        n += hit
    tmp = tp + ".tmp"
    with open(tmp, "w", newline="") as fh:
        csv.writer(fh).writerows(rows)
    os.replace(tmp, tp)
    return n


def split(d, data, now=None):
    now = now or datetime.now(IST)
    sp = os.path.join(d, "state.json")
    with open(sp) as fh:
        state = json.load(fh)
    books = state.get("books") or {}
    if OLD not in books:
        raise SystemExit(f"no book {OLD!r} in state.json (already split?)")
    if NEW in books:
        raise SystemExit(f"{NEW!r} already exists")
    closed, sent = close_open(d, state, data)
    retire_book.write_atomic(sp, json.dumps(state, indent=1))           # the closes, before the archive copy
    arch, b = retire_book.retire(d, OLD, "momentum15m_v1", "data/mom15", "mom15", now)
    with open(sp) as fh:
        state = json.load(fh)
    state["books"] = {(NEW if k == OLD else k): v for k, v in state["books"].items()}
    state["mom15_v1"] = state.pop("mom15", None)
    n = rename_rows(os.path.join(d, "trades.csv"), OLD, NEW)
    b = state["books"][NEW]
    lines = [f"{OLD} retired as \"{NEW}\": ${b['balance']:,.2f} after {b.get('trades', 0)} trades "
             f"({b.get('wins', 0)} won), shown under past strategies."]
    for sym, side, net in closed:
        lines.append(f"  closed at market ({REASON}): {side} {sym} ${net:+,.2f}")
    lines.append("New paper books: MOMENTUM 15M LONG and MOMENTUM 15M SHORT, $1,000 each (5% margin x 5x, max 4 "
                 "each, stop 3 candles 0.3-5%, breakeven at +8%, trail 15%, out after 72 h, funding applied).")
    state["announce"] = "\n".join(lines)
    retire_book.write_atomic(sp, json.dumps(state, indent=1))
    return arch, b, closed, n, sent


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--service", default="binance-bot")
    ap.add_argument("--yes", action="store_true")
    a = ap.parse_args()
    d = os.path.abspath(os.path.expanduser(a.dir))
    if subprocess.run(["systemctl", "is-active", "--quiet", a.service]).returncode == 0:
        raise SystemExit(f"{a.service} is running: stop it first")
    if not a.yes:
        raise SystemExit("add --yes")
    import bot as B                                    # the bot's own Binance client, public endpoints, no key
    data = B.Binance("https://fapi.binance.com", "", "", "mom15-split")
    arch, b, closed, n, sent = split(d, data)
    print(f"closed at market: {closed or 'none'}")
    print(f"{NEW}: balance ${b['balance']:.2f}, {b.get('trades', 0)} trades, {b.get('wins', 0)} won, retired "
          f"{b['retired_at']}; {n} trades.csv rows renamed; archived -> {arch}")
    for s in sent:
        print("(Telegram, not sent by this tool)", s.replace("\n", " | "))


if __name__ == "__main__":
    main()

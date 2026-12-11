#!/usr/bin/env python3
"""WILD SHORT NEUTRAL dry run: today's universe, the 30 WILD coins and every target from Binance public data, for
a $1,000 book (or --equity). Read-only: public endpoints, no keys, nothing saved (temporary folder, deleted).
    venv/bin/python tools/wild_dryrun.py [--equity 1000]"""
import argparse
import os
import shutil
import sys
import tempfile
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import bot  # noqa: E402
import wild as W  # noqa: E402


class DryBot:
    def __init__(self, d, equity):
        self.cfg = {"data_dir": d}
        self.state = {"books": {W.BOOK: bot.Bot.new_book(equity)}}
        self.data = bot.Binance("https://fapi.binance.com", "", "", "wild-dryrun")
        self.new_book = bot.Bot.new_book

    def save_state(self):
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--equity", type=float, default=1000.0)
    a = ap.parse_args()
    d = tempfile.mkdtemp()
    try:
        w = W.Wild(DryBot(d, a.equity))
        now = time.time()
        t0 = time.time()
        p = w.compute(now)
        print(f"Dry run {datetime.fromtimestamp(now, W.IST):%d %b %Y %H:%M} IST: closed daily candles up to "
              f"{p['latest_day']} UTC ({time.time() - t0:.0f} s)")
        print(f"Candidates {p['candidates']} (TRADING USDT perps, no delisting date, minus stables / BTCDOM), "
              f"daily data for {p['fetched']}, ranked {len(p['ranked'])}, valid volatility {p['valid']}; "
              f"universe {len(p['universe'])}; equity ${p['equity']:,.2f}")
        if p["valid"] < w.c["min_valid"]:
            print(f"!! fewer than {w.c['min_valid']} valid coins: the bot would SKIP today")
        print(f"\nThe {len(p['wild'])} WILD coins (highest 14-day volatility of daily returns):")
        print(f"{'#':>3} {'symbol':<16}{'vol 14d':>9}{'vol rank':>9}{'avg $vol 7d':>14}{'target':>10}")
        vrank = {s: i + 1 for i, s in enumerate(p["universe"])}
        for i, s in enumerate(p["wild"], 1):
            print(f"{i:>3} {s:<16}{p['vol'][s] * 100:>8.2f}%{vrank[s]:>9}{p['qvol'][s] / 1e6:>12.1f}M"
                  f"{p['targets'][s]:>+10.2f}")
        print(f"\nAll {len(p['targets'])} targets (USD, + long / - short), by 7-day volume rank:")
        cells = [f"{i:>3} {s.replace('USDT', ''):<10}{p['targets'][s]:>+8.2f}" for i, s in enumerate(p["universe"], 1)]
        for j in range(0, len(cells), 4):
            print("   ".join(cells[j:j + 4]))
        t = p["targets"]
        lg, sh = sum(v for v in t.values() if v > 0), -sum(v for v in t.values() if v < 0)
        print(f"\nLegs before netting: long {len(p['universe'])} x ${2.25 * p['equity'] / len(p['universe']):.2f} = "
              f"${2.25 * p['equity']:,.2f}, short {len(p['wild'])} x ${2.25 * p['equity'] / len(p['wild']):.2f} = "
              f"${2.25 * p['equity']:,.2f}")
        print(f"After netting: long ${lg:,.2f} ({sum(1 for v in t.values() if v > 0)} coins), short ${sh:,.2f} "
              f"({sum(1 for v in t.values() if v < 0)} coins), net ${lg - sh:+.2f}, gross ${lg + sh:,.2f}")
        ex = [s for s in w.meta if W.is_stable(s, w.meta[s]["base"]) or s in W.EXCLUDE]
        dl = [s for s in w.meta if not w.tradable(s)]
        print(f"\nExcluded as stable / BTCDOM: {', '.join(sorted(ex))}")
        print(f"Not tradable (status or delisting date): {len(dl)}: {', '.join(sorted(dl)[:25])}{' ...' if len(dl) > 25 else ''}")
        peg = [r for r in p.get("ranked", [])]
        print(f"Requests: exchangeInfo 1, daily klines {p['candidates']}, premiumIndex 1. Nothing saved.")
    finally:
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    main()

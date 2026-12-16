"""4H BREADTH BREAKOUT dry check (16 Dec 2026): this month's top 50 (the book's rule) and the breadth on the last
closed 4h candle (long %, short %, the gate), with the coins that signal. Public Binance endpoints only (no key);
opens no trade. Usage: python tools/breadth4h_dryrun.py"""
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import breadth4h as B  # noqa: E402
import wild  # noqa: E402

BASE = "https://fapi.binance.com"


def get(path, params=None):
    for i in range(3):
        r = requests.get(BASE + path, params=params, timeout=15, headers={"User-Agent": "breadth4h-dryrun"})
        if r.status_code == 200:
            return r.json()
        time.sleep(1 + i)
    r.raise_for_status()


def main():
    c = B.load_cfg({})
    now = time.time()
    ms = B.month_start(now)
    info = get("/fapi/v1/exchangeInfo")["symbols"]
    cands = [s["symbol"] for s in info if s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT"
             and s.get("status") == "TRADING" and s["symbol"] not in wild.EXCLUDE
             and not wild.is_stable(s["symbol"], s.get("baseAsset"))
             and not wild.is_commodity(s["symbol"], s.get("baseAsset"), s.get("underlyingType", "COIN"),
                                       s.get("underlyingSubType") or ())]

    def d1(s):
        k = get("/fapi/v1/klines", {"symbol": s, "interval": "1d", "startTime": (ms - 31 * B.DAY) * 1000,
                                    "endTime": ms * 1000 - 1, "limit": 35})
        return s, {int(x[0]) // 1000: float(x[7]) for x in k or []}
    with ThreadPoolExecutor(4) as ex:
        days = dict(ex.map(d1, cands))
    top = B.top_by_volume(days, ms, c["top_n"], c["uni_days"])
    print(f"Top {len(top)} for {datetime.fromtimestamp(ms, timezone.utc):%Y-%m} ({len(cands)} crypto perpetuals, "
          f"avg daily quote volume over the 30 days before the 1st):")
    print("  " + ", ".join(f"{i + 1}. {s[:-4]}" for i, s in enumerate(top)))
    qv = {x["symbol"]: float(x["quoteVolume"]) for x in get("/fapi/v1/ticker/24hr")}
    close = int(now // B.H4 * B.H4)
    expect = close - B.H4

    def k4(s):
        cs = B.closed(B.parse_klines(get("/fapi/v1/klines", {"symbol": s, "interval": "4h", "limit": c["klines"]})),
                      close)
        return s, cs if cs and cs[-1]["t"] == expect else None
    with ThreadPoolExecutor(4) as ex:
        got = dict(ex.map(k4, top))
    elig, sigs = 0, []
    for s in top:
        cs = got.get(s)
        if not cs or len(cs) < c["min_candles"] or qv.get(s, 0) < c["min_qvol"]:
            continue
        elig += 1
        side, inf = B.signal(cs, c)
        if side:
            sigs.append((s, side, inf))
    nl = sum(x[1] == "LONG" for x in sigs)
    ns = sum(x[1] == "SHORT" for x in sigs)
    g = B.gate(nl, ns, elig, c["gate"])
    print(f"\nLast closed 4h candle: {B.ist(expect)[:16]} - {B.ist(close)[11:16]} IST | eligible {elig} "
          f"(top 50, 24h vol >= ${c['min_qvol'] / 1e6:.0f}M, >= {c['min_candles']} candles)")
    print(f"  LONG  {nl:2d} = {g['long_pct'] * 100:5.1f}%  gate {'PASSED' if g['LONG'] else 'no'}")
    print(f"  SHORT {ns:2d} = {g['short_pct'] * 100:5.1f}%  gate {'PASSED' if g['SHORT'] else 'no'}  (needs "
          f"{c['gate'] * 100:.0f}%)")
    for s, side, inf in sigs:
        print(f"    {side:5s} {s:14s} close {inf['close']:.6g} vs 20-candle {'high' if side == 'LONG' else 'low'} "
              f"{(inf['hh'] if side == 'LONG' else inf['ll']):.6g}, EMA200 {inf['ema']:.6g}")
    print("No trades opened (dry check).")


if __name__ == "__main__":
    main()

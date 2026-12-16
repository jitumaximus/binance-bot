"""FUNDING FLUSH dry check (16 Dec 2026): the coins in the book's universe (TRADING USDT-M perpetuals, 24h
quoteVolume >= $20M) whose current (predicted) funding is <= -0.10%, with their 4h return: close of the last closed
5m candle vs the close of the 5m candle 4h before it. Public Binance endpoints only (no key); opens no trade.
Usage: python tools/funding_flush_dryrun.py"""
import os
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import funding_flush as F  # noqa: E402

BASE = "https://fapi.binance.com"
IST = ZoneInfo("Asia/Kolkata")


def get(path, params=None):
    r = requests.get(BASE + path, params=params, timeout=15, headers={"User-Agent": "funding-flush-dryrun"})
    r.raise_for_status()
    return r.json()


def main():
    c = F.load_cfg({})
    trading = {s["symbol"] for s in get("/fapi/v1/exchangeInfo")["symbols"]
               if s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT" and s.get("status") == "TRADING"}
    qv = {x["symbol"]: float(x["quoteVolume"]) for x in get("/fapi/v1/ticker/24hr")}
    uni = {s for s in trading if qv.get(s, 0) >= c["min_qvol"]}
    pi = get("/fapi/v1/premiumIndex")
    neg = sorted(((x["symbol"], float(x["lastFundingRate"]), int(x["nextFundingTime"])) for x in pi
                  if x["symbol"] in uni and float(x["lastFundingRate"]) <= c["rate_th"]), key=lambda r: r[1])
    now = time.time()
    print(f"{datetime.now(IST):%Y-%m-%d %H:%M} IST | universe {len(uni)} coins (TRADING, 24h vol >= "
          f"${c['min_qvol'] / 1e6:.0f}M) | funding <= {c['rate_th'] * 100:.2f}%: {len(neg)}")
    for sym, rate, nft in neg:
        end = int(now // 300 * 300)                                   # the last closed 5m candle ends here
        kl = get("/fapi/v1/klines", {"symbol": sym, "interval": "5m", "endTime": end * 1000, "limit": 52})
        ret = F.ret_4h([{"time": int(k[0]) // 1000, "close": float(k[4])} for k in kl], end * 1000)
        ok = "PASS" if ret is not None and ret < c["ret_cut"] else "no"
        print(f"  {sym:16s} funding {rate * 100:+.4f}%  next {datetime.fromtimestamp(nft / 1000, IST):%H:%M} IST  "
              f"4h {'n/a' if ret is None else f'{ret * 100:+.2f}%':>8s}  24h vol ${qv[sym] / 1e6:,.0f}M  "
              f"4h rule: {ok}")
    print("No trades opened (dry check).")


if __name__ == "__main__":
    main()

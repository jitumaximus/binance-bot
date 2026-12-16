"""4H BREADTH BREAKOUT replay (16 Dec 2026): the live rule functions of breadth4h.py over trading-lab
data_binance_2025 (5m candles, volume = quote volume), to prove the bot matches the backtest before it trades.

Input: a folder of per-coin JSON files made from the 5m data (4h candles on UTC boundaries [t, o, h, l, c, qv] and
daily quote volume {day open: qv}), e.g. by the prep step in the deploy notes. For each 4h close: the monthly top 50
(breadth4h.top_by_volume over the 30 full days before the 1st), eligible = in the top 50, 24h quote volume (the 6
candles up to c) >= $50M, >= 200 closed candles; breadth4h.signal on the last 498 closed candles (the live fetch:
499 minus the unfinished one); breadth4h.gate. Prints every close that passes the gate.
Usage: python tools/breadth4h_replay.py <folder> [--all]"""
import json
import os
import sys
from array import array
from math import nan
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import breadth4h as B  # noqa: E402
import wild  # noqa: E402


def main(folder, show_all=False):
    c = B.load_cfg({})
    files = {fn[:-5]: os.path.join(folder, fn) for fn in sorted(os.listdir(folder)) if fn.endswith(".json")}
    files = {s: f for s, f in files.items()
             if not (s in wild.EXCLUDE or wild.is_stable(s) or wild.is_commodity(s))}
    days, span = {}, {}
    for s, f in files.items():                            # pass 1: daily volume only (small)
        d = json.load(open(f))
        days[s] = {int(t): v for t, v in d["day"].items()}
        span[s] = (int(d["c4"][0][0]), int(d["c4"][-1][0]))
        del d
    t0, t1 = min(a for a, _ in span.values()), max(b for _, b in span.values())
    tops, need = {}, set()
    m = B.month_start(t0)
    while m <= t1 + 31 * B.DAY:
        tops[m] = B.top_by_volume(days, m, c["top_n"], c["uni_days"])
        need |= set(tops[m])
        m = B.month_start(m + 32 * B.DAY)
    g0 = (t0 // B.H4) * B.H4
    n_slots = (t1 - g0) // B.H4 + 1
    data = {}                                             # pass 2: 4h candles on one grid, compact arrays
    for s in sorted(need):
        d = json.load(open(files[s]))
        cols = [array("d", [nan]) * n_slots for _ in range(5)]
        for k in d["c4"]:
            j = (int(k[0]) - g0) // B.H4
            for col, v in zip(cols, (k[2], k[3], k[4], k[5], k[1])):
                col[j] = v
        del d
        cnt = array("i", [0]) * n_slots                  # closed candles so far
        run = 0
        for j in range(n_slots):
            run += cols[2][j] == cols[2][j]
            cnt[j] = run
        data[s] = (cols, cnt)
    passes = []
    t = g0 + B.H4
    while t <= t1:
        ms = B.month_start(t + B.H4)                      # the check runs at the close t + 4h
        j = (t - g0) // B.H4
        elig, nl, ns = 0, 0, 0
        for s in tops.get(ms, []):
            if s not in data:
                continue
            (hi, lo, cl, qv, op), cnt = data[s]
            if cl[j] != cl[j] or cnt[j] < c["min_candles"]:
                continue
            q24 = sum(v for v in qv[max(0, j - 5):j + 1] if v == v)
            if q24 < c["min_qvol"]:
                continue
            elig += 1
            cs, k = [], j
            while k >= 0 and len(cs) < c["klines"] - 1:
                if cl[k] == cl[k]:
                    cs.append({"t": g0 + k * B.H4, "o": op[k], "h": hi[k], "l": lo[k], "c": cl[k]})
                k -= 1
            cs.reverse()
            side, _ = B.signal(cs, c)
            nl += side == "LONG"
            ns += side == "SHORT"
        g = B.gate(nl, ns, elig, c["gate"])
        close_ist = datetime.fromtimestamp(t + B.H4, B.IST).strftime("%Y-%m-%d %H:%M")
        for side in ("LONG", "SHORT"):
            if g[side]:
                passes.append((close_ist, side, nl if side == "LONG" else ns, elig))
        if show_all and elig:
            print(f"{close_ist} eligible {elig} long {nl} short {ns}")
        t += B.H4
    for p in passes:
        print(f"{p[0]} IST {p[1]:5s} {p[2]} of {p[3]}")
    print(f"\n{len(passes)} closes pass the gate: {sum(p[1] == 'LONG' for p in passes)} long, "
          f"{sum(p[1] == 'SHORT' for p in passes)} short")


if __name__ == "__main__":
    main(sys.argv[1], "--all" in sys.argv)

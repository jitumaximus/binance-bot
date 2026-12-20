#!/usr/bin/env python3
"""Retire one book (20 Dec 2026, first used for FUNDING FLUSH), the way tools/reset_books.py retires books: copy
trades.csv, events.jsonl, candidates.csv and state.json (+ the book's own log folder) into
data/archive/<IST date>_<tag>/ (copies; nothing is deleted), then stamp books[NAME]["retired_at"] in state.json. Its
balance, trades and wins stay as they are (the dashboard's retired section). Nothing else in state.json changes.

  venv/bin/python tools/retire_book.py --dir ~/binance-bot --book "FUNDING FLUSH" --tag funding_flush \
      --own data/funding_flush --state-key flush --yes

Refuses while the binance-bot service is running, or while the book holds an open trade (it never closes trades).
Switch the book off in .env too (FUNDING FLUSH: FLUSH_ENABLED=0, the default since 20 Dec 2026).
"""
import argparse
import json
import os
import shutil
import subprocess
from datetime import datetime
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
FILES = ("trades.csv", "events.jsonl", "candidates.csv", "state.json")


def write_atomic(path, text):
    tmp = path + ".tmp"
    with open(tmp, "w", newline="") as fh:
        fh.write(text)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def open_in(state, book, key):
    b = (state.get("books") or {}).get(book) or {}
    out = ([b["open_trade"]] if b.get("open_trade") else []) + list(b.get("more_trades") or [])
    if key:
        out += list((state.get(key) or {}).get("pos") or [])
    return [t.get("symbol") for t in out if isinstance(t, dict)]


def retire(d, book, tag, own=None, key=None, now=None):
    """Archive and retire. Returns (archive folder, the book's state entry)."""
    now = now or datetime.now(IST)
    with open(os.path.join(d, "state.json")) as fh:
        state = json.load(fh)
    b = (state.get("books") or {}).get(book)
    if not b:
        raise SystemExit(f"no book {book!r} in state.json")
    left = open_in(state, book, key)
    if left:
        raise SystemExit(f"{book} has open trades, not retiring: {left}")
    arch = os.path.join(d, "data", "archive", now.strftime("%Y-%m-%d") + f"_{tag}")
    if os.path.exists(arch):
        arch += now.strftime("_%H%M%S")
    os.makedirs(arch)
    for f in FILES:
        p = os.path.join(d, f)
        if os.path.exists(p):
            shutil.copy2(p, os.path.join(arch, f))
    if own and os.path.isdir(os.path.join(d, own)):
        shutil.copytree(os.path.join(d, own), os.path.join(arch, os.path.basename(own.rstrip("/"))))
    b["retired_at"] = b.get("retired_at") or now.isoformat(timespec="seconds")
    if key and isinstance(state.get(key), dict):
        state[key]["retired_at"] = b["retired_at"]
    with open(os.path.join(arch, "book.json"), "w") as fh:      # the book's final state on its own
        json.dump({"book": book, "retired_at": b["retired_at"], "books_entry": b,
                   key or "own": state.get(key) if key else None}, fh, indent=1)
    write_atomic(os.path.join(d, "state.json"), json.dumps(state, indent=1))
    return arch, b


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--book", required=True)
    ap.add_argument("--tag", required=True, help="archive folder suffix: data/archive/<IST date>_<tag>")
    ap.add_argument("--own", default="", help="the book's own log folder, copied too (e.g. data/funding_flush)")
    ap.add_argument("--state-key", default="", help="the book's own state.json key (e.g. flush): stamped too")
    ap.add_argument("--service", default="binance-bot")
    ap.add_argument("--yes", action="store_true")
    a = ap.parse_args()
    d = os.path.abspath(os.path.expanduser(a.dir))
    if subprocess.run(["systemctl", "is-active", "--quiet", a.service]).returncode == 0:
        raise SystemExit(f"{a.service} is running: stop it first")
    if not a.yes:
        raise SystemExit("add --yes")
    arch, b = retire(d, a.book, a.tag, a.own or None, a.state_key or None)
    print(f"{a.book} retired at {b['retired_at']}: balance ${b['balance']:.2f}, {b.get('trades', 0)} trades, "
          f"{b.get('wins', 0)} won; archived -> {arch}")


if __name__ == "__main__":
    main()

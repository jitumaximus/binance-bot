"""20 Dec 2026: tools/retire_book.py (FUNDING FLUSH retired) and FLUSH_ENABLED off by default."""
import json
import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))
import retire_book as RB  # noqa: E402


def folder(pos=None):
    d = tempfile.mkdtemp()
    st = {"books": {"FUNDING FLUSH": {"start": 1000.0, "balance": 687.9, "open_trade": None, "trades": 37, "wins": 12},
                    "MOMENTUM 15M": {"start": 1000.0, "balance": 970.0, "open_trade": None}},
          "flush": {"pos": pos or [], "paused": True}, "mom15": {"pos": [{"symbol": "XUSDT"}]}}
    with open(os.path.join(d, "state.json"), "w") as fh:
        json.dump(st, fh)
    for f in ("trades.csv", "events.jsonl"):
        with open(os.path.join(d, f), "w") as fh:
            fh.write("x\n")
    os.makedirs(os.path.join(d, "data", "funding_flush"))
    with open(os.path.join(d, "data", "funding_flush", "trades.csv"), "w") as fh:
        fh.write("symbol\nOUSDT\n")
    return d


class Retire(unittest.TestCase):
    def test_archives_and_stamps_only_that_book(self):
        d = folder()
        arch, b = RB.retire(d, "FUNDING FLUSH", "funding_flush", "data/funding_flush", "flush")
        self.assertTrue(arch.endswith("_funding_flush"))
        for f in ("state.json", "trades.csv", "events.jsonl", "funding_flush/trades.csv", "book.json"):
            self.assertTrue(os.path.exists(os.path.join(arch, f)), f)
        with open(os.path.join(d, "state.json")) as fh:
            st = json.load(fh)
        ff = st["books"]["FUNDING FLUSH"]
        self.assertTrue(ff["retired_at"])
        self.assertEqual((ff["balance"], ff["trades"], ff["wins"]), (687.9, 37, 12))
        self.assertNotIn("retired_at", st["books"]["MOMENTUM 15M"])
        self.assertEqual(st["mom15"]["pos"], [{"symbol": "XUSDT"}])     # other books untouched
        with open(os.path.join(arch, "book.json")) as fh:
            self.assertEqual(json.load(fh)["books_entry"]["balance"], 687.9)

    def test_refuses_with_an_open_trade(self):
        d = folder(pos=[{"symbol": "OUSDT"}])
        with self.assertRaises(SystemExit):
            RB.retire(d, "FUNDING FLUSH", "funding_flush", "data/funding_flush", "flush")
        self.assertFalse(os.path.exists(os.path.join(d, "data", "archive")))

    def test_flush_off_by_default(self):
        import bot
        old = os.environ.pop("FLUSH_ENABLED", None)
        try:
            self.assertFalse(bot.make_cfg()["enable_flush"])
        finally:
            if old is not None:
                os.environ["FLUSH_ENABLED"] = old


if __name__ == "__main__":
    unittest.main()

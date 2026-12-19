import json
from pathlib import Path
import random
import sqlite3
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent
CLI = ROOT / "pitwall.py"


def cli(*args):
    return subprocess.run([sys.executable, str(CLI), *map(str, args)],
                          capture_output=True, text=True, timeout=10)


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.feed = root / "feed.jsonl"
        self.db = root / "live.sqlite"
        self.ref = root / "reference.sqlite"
        self.feed.write_text(self.ok("sample"), encoding="utf-8")

    def ok(self, *args):
        result = cli(*args)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def run_feed(self, *args, db=None):
        return json.loads(self.ok("run", self.feed, db or self.db, *args))

    def timeline(self, db=None):
        return [json.loads(line) for line in self.ok("timeline", db or self.db).splitlines()]

    def test_watermark_tie_is_accepted_but_not_final(self):
        resume = self.run_feed("--batch-size", 3, "--max-batches", 1)
        self.assertFalse(resume["done"])
        self.assertEqual(resume["watermark_ms"], 1300)
        self.assertEqual([x["id"] for x in self.timeline()], ["a"])
        result = self.run_feed()
        self.assertTrue(result["done"])
        self.assertEqual([x["id"] for x in self.timeline()], ["a", "b", "c", "e", "f"])
        for field, expected in {
            "accepted": 5, "reordered_within_budget": 1, "duplicates": 1,
            "too_late": 1, "conflicting_ids": 1, "max_lag_ms": 501,
        }.items():
            self.assertEqual(result[field], expected, field)
        self.assertEqual(json.loads(self.ok("status", self.db)), result)
        self.assertEqual(self.run_feed("--batch-size", 1), result)

    def test_crash_rolls_back_rows_counters_and_cursor(self):
        before = self.run_feed("--batch-size", 2, "--max-batches", 1)
        # Kill the actual writer after a new row is inserted but before commit.
        script = """
import hashlib, os, sqlite3, sys
from pitwall import batch
feed, path = sys.argv[1:]
db = sqlite3.connect(path)
db.row_factory = sqlite3.Row
db.create_function("abort_process", 0, lambda: os._exit(73))
db.execute("CREATE TEMP TRIGGER unplug AFTER INSERT ON events BEGIN SELECT abort_process(); END")
with open(feed, "rb") as stream:
    batch(db, stream, hashlib.sha256(stream.read()).hexdigest(), 500, 256)
raise AssertionError("injection failed")
"""
        crashed = subprocess.run([sys.executable, "-c", script, str(self.feed), str(self.db)],
                                 cwd=ROOT, capture_output=True, text=True, timeout=10)
        self.assertEqual(crashed.returncode, 73, crashed.stderr)
        self.assertEqual(json.loads(self.ok("status", self.db)), before)
        with sqlite3.connect(self.db) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 2)
        self.assertEqual(self.run_feed(), self.run_feed(db=self.ref))
        self.assertEqual(self.timeline(), self.timeline(self.ref))

    def test_invalid_line_rolls_back_its_batch(self):
        original = self.feed.read_text()
        self.feed.write_text(original + '{"at_ms":true}\n')
        result = cli("run", self.feed, self.db, "--batch-size", "6")
        self.assertEqual(result.returncode, 1)
        self.assertIn(f"invalid event at byte {len(original.encode())}", result.stderr)
        checkpoint = json.loads(self.ok("status", self.db))
        self.assertEqual(checkpoint["accepted"], 3)
        self.assertFalse(checkpoint["done"])

    def test_refuses_changed_input_or_configuration(self):
        self.run_feed("--batch-size", 2, "--max-batches", 1)
        self.assertIn("lateness budget changed", cli("run", self.feed, self.db,
                      "--lateness-ms", "501").stderr)
        with self.feed.open("a") as f:
            f.write(self.feed.read_text().splitlines()[0] + "\n")
        self.assertIn("source contents", cli("run", self.feed, self.db).stderr)

    def test_validation(self):
        for i, line in enumerate([
            '{"id":"x","at_ms":true,"car":"P1","sector":1}',
            '{"id":"x","id":"y","at_ms":1,"car":"P1","sector":1}',
            '{"id":"x","at_ms":0,"car":"P1","sector":4}',
            " " * 4097,
        ]):
            with self.subTest(line=line[:50]):
                self.feed.write_text(line + "\n")
                result = cli("run", self.feed, self.db.with_suffix(f".{i}.sqlite"))
                self.assertEqual(result.returncode, 1)
                self.assertIn("invalid event at byte 0", result.stderr)

    def test_batch_sizes_and_prefixes_match_independent_model(self):
        rng = random.Random(71)
        arrivals = [{"id": f"x{rng.randrange(160):03d}",
                     "at_ms": step * 35 + rng.randrange(1000),
                     "car": "P12", "sector": rng.randrange(1, 4)}
                    for step in range(230)]
        seen = set()
        expected = []
        high = 0
        for event in arrivals:
            if event["id"] in seen:
                continue
            seen.add(event["id"])
            high = max(high, event["at_ms"])
            if event["at_ms"] >= high - 500:
                expected.append(event)
        expected.sort(key=lambda e: (e["at_ms"], e["id"]))
        self.feed.write_text("".join(json.dumps(row) + "\n" for row in arrivals))
        prefix = []
        while True:
            current = self.run_feed("--batch-size", 17, "--max-batches", 1)
            rows = self.timeline()
            self.assertEqual(rows[:len(prefix)], prefix)
            self.assertEqual(rows, expected[:len(rows)])
            prefix = rows
            if current["done"]:
                break
        self.assertEqual(prefix, expected)
        self.assertEqual(current, self.run_feed("--batch-size", 64, db=self.ref))

    def test_empty_feed(self):
        self.feed.write_bytes(b"")
        self.assertTrue(self.run_feed()["done"])
        self.assertEqual(self.timeline(), [])


if __name__ == "__main__":
    unittest.main()

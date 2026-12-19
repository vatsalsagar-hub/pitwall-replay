"""Deterministic timing-feed replay. Python 3.10+, standard library only."""
import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import sys

MAX_LINE = 4096
MAX_MS = 10**12
TOKEN = re.compile(r"[A-Za-z0-9_-]{1,48}")
SCHEMA = """
CREATE TABLE IF NOT EXISTS checkpoint(
    id INTEGER PRIMARY KEY CHECK(id=1), digest TEXT NOT NULL,
    lateness INTEGER NOT NULL, cursor INTEGER NOT NULL DEFAULT 0,
    high INTEGER, done INTEGER NOT NULL DEFAULT 0,
    accepted INTEGER NOT NULL DEFAULT 0, late INTEGER NOT NULL DEFAULT 0,
    duplicate INTEGER NOT NULL DEFAULT 0, conflict INTEGER NOT NULL DEFAULT 0,
    reordered INTEGER NOT NULL DEFAULT 0, max_lag INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS events(
    event_id TEXT PRIMARY KEY, at_ms INTEGER NOT NULL,
    car TEXT NOT NULL, sector INTEGER NOT NULL, late INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS timeline ON events(at_ms, event_id) WHERE late=0;
"""
FIXTURE = [
    ("a", 1000, "P12", 1),
    ("c", 1800, "P27", 1),
    ("b", 1300, "P12", 2),
    ("b", 1300, "P12", 2),
    ("d", 1299, "P27", 2),
    ("c", 2000, "P27", 1),
    ("e", 2300, "P12", 3),
    ("f", 2300, "P27", 3),
]


def encode(event):
    return dict(zip(("id", "at_ms", "car", "sector"), event))


def unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("repeated JSON key")
        result[key] = value
    return result


def parse(line):
    item = json.loads(line.decode("utf-8"), object_pairs_hook=unique_fields)
    if not isinstance(item, dict) or item.keys() != {"id", "at_ms", "car", "sector"}:
        raise ValueError("expected id, at_ms, car and sector")
    ident, at_ms, car, sector = (item[k] for k in ("id", "at_ms", "car", "sector"))
    if not all(isinstance(x, str) and TOKEN.fullmatch(x) for x in (ident, car)):
        raise ValueError("id/car must be 1–48 ASCII letters, digits, underscores or hyphens")
    if type(at_ms) is not int or not 0 <= at_ms <= MAX_MS:
        raise ValueError("at_ms outside bounds")
    if type(sector) is not int or sector not in (1, 2, 3):
        raise ValueError("sector must be 1, 2 or 3")
    return ident, at_ms, car, sector


def state(db):
    row = db.execute("SELECT * FROM checkpoint WHERE id=1").fetchone()
    if row is None:
        raise ValueError("database has no replay checkpoint")
    return dict(row)


def batch(db, source, digest, lateness, size):
    # SQLite rolls back this entire transaction, including the cursor, on error.
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT OR IGNORE INTO checkpoint(id,digest,lateness) VALUES(1,?,?)",
                   (digest, lateness))
        cp = state(db)
        if (cp["digest"], cp["lateness"]) != (digest, lateness):
            raise ValueError("source contents or lateness budget changed; use a new database")
        if cp["done"]:
            return True
        source.seek(cp["cursor"])
        for _ in range(size):
            offset = source.tell()
            line = source.readline(MAX_LINE + 1)
            if not line:
                cp["done"] = 1
                break
            try:
                if len(line) > MAX_LINE:
                    raise ValueError("line exceeds 4096 bytes")
                ident, at_ms, car, sector = parse(line)
            except ValueError as exc:
                raise ValueError(f"invalid event at byte {offset}: {exc}") from exc
            previous = db.execute("SELECT at_ms,car,sector FROM events WHERE event_id=?",
                                  (ident,)).fetchone()
            if previous is not None:
                key = "duplicate" if tuple(previous) == (at_ms, car, sector) else "conflict"
                cp[key] += 1
                continue
            high = cp["high"]
            lag = 0 if high is None else max(0, high - at_ms)
            too_late = lag > lateness
            db.execute("INSERT INTO events VALUES(?,?,?,?,?)",
                       (ident, at_ms, car, sector, too_late))
            cp["late" if too_late else "accepted"] += 1
            cp["reordered"] += int(not too_late and lag > 0)
            cp["max_lag"] = max(cp["max_lag"], lag)
            cp["high"] = at_ms if high is None else max(high, at_ms)
        cp["cursor"] = source.tell()
        db.execute("""UPDATE checkpoint SET cursor=:cursor, high=:high, done=:done,
                      accepted=:accepted, late=:late, duplicate=:duplicate,
                      conflict=:conflict, reordered=:reordered, max_lag=:max_lag WHERE id=1""", cp)
        return bool(cp["done"])


def replay(source_path, db_path, lateness, batch_size, max_batches):
    if db_path.exists() and source_path.samefile(db_path):
        raise ValueError("source and database must be different files")
    with source_path.open("rb") as source, closing(sqlite3.connect(db_path)) as db:
        digest = hashlib.sha256()
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
        fingerprint = digest.hexdigest()
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA synchronous=FULL")
        db.executescript(SCHEMA)
        iterations = 0
        while max_batches is None or iterations < max_batches:
            if batch(db, source, fingerprint, lateness, batch_size):
                break
            iterations += 1
        return report(state(db))


def report(cp):
    high = cp["high"]
    return {
        "done": bool(cp["done"]), "cursor_bytes": cp["cursor"],
        "lateness_ms": cp["lateness"], "max_seen_ms": high,
        "watermark_ms": None if high is None else high - cp["lateness"],
        "accepted": cp["accepted"], "too_late": cp["late"],
        "duplicates": cp["duplicate"], "conflicting_ids": cp["conflict"],
        "reordered_within_budget": cp["reordered"], "max_lag_ms": cp["max_lag"],
    }


def inspect(path, command):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")  # Consistent checkpoint and timeline snapshot.
        cp = state(db)
        if command == "status":
            print(json.dumps(report(cp), sort_keys=True))
            return
        query = "SELECT event_id,at_ms,car,sector FROM events WHERE late=0"
        params = ()
        if not cp["done"]:
            if cp["high"] is None:
                return
            query += " AND at_ms < ?"
            params = (cp["high"] - cp["lateness"],)
        for event in db.execute(query + " ORDER BY at_ms,event_id", params):
            print(json.dumps(encode(event), separators=(",", ":")))


def integer(value):
    parsed = int(value)
    if not 0 <= parsed <= MAX_MS:
        raise argparse.ArgumentTypeError("expected a nonnegative integer <= 10^12")
    return parsed


def positive(value):
    parsed = integer(value)
    if parsed == 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return parsed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("sample", help="print a synthetic JSONL timing feed")
    run = sub.add_parser("run", help="ingest or resume a feed")
    run.add_argument("source", type=Path)
    run.add_argument("database", type=Path)
    run.add_argument("--lateness-ms", type=integer, default=500)
    run.add_argument("--batch-size", type=positive, default=256)
    run.add_argument("--max-batches", type=positive)
    for command in ("status", "timeline"):
        sub.add_parser(command).add_argument("database", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "sample":
            for event in FIXTURE:
                print(json.dumps(encode(event), separators=(",", ":")))
        elif args.command == "run":
            result = replay(args.source, args.database, args.lateness_ms,
                            args.batch_size, args.max_batches)
            print(json.dumps(result, sort_keys=True))
        else:
            inspect(args.database, args.command)
    except (OSError, ValueError, sqlite3.Error, RecursionError) as exc:
        print(f"pitwall: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

# Pitwall Replay

A local replay tool for a synthetic motorsport sector-timing feed. Cars cross
timing lines in one order; their packets may arrive in another. The goal here
is to reconstruct a stable timeline, not to rank drivers by lap time.

## Run the demo

Python 3.10+; no packages or network required. Start in a fresh working
directory or use a new database name if repeating from scratch.

~~~sh
python3 pitwall.py sample > race.jsonl
python3 pitwall.py run race.jsonl race.sqlite --batch-size 3 --max-batches 1
python3 pitwall.py timeline race.sqlite
python3 pitwall.py run race.jsonl race.sqlite
python3 pitwall.py timeline race.sqlite
python3 -m unittest -v
~~~

The first timeline prints only event **a**. At that point, the watermark is
1300 ms: **b** is exactly on it and can still be tied by another packet.
After resuming, the final IDs are **a, b, c, e, f**. The summary counts one
exact duplicate, one conflicting ID, one accepted out-of-order packet and
one too-late packet. The worst observed lag is 501 ms.

## Design

- **Arrival order is file order.** Each UTF-8 JSON line has an ID, a car ID,
  a sector (1–3) and an integer timestamp in milliseconds from session start.
  All cars are assumed to share that clock. The first valid occurrence of
  each ID wins, even if too late; repeats are counted separately from
  conflicts. Neither changes the watermark.
- **Event-time watermark.** Subtract the lateness budget (500 ms by default)
  from the largest timestamp seen so far. Accept packets on or above that
  boundary, but expose only accepted packets *strictly below* it while input
  remains. At EOF, expose the rest. Sort by timestamp, then ID, so a timeline
  printed mid-run is a prefix of the final timeline.
- **Restart without double-counting.** A SQLite transaction writes the
  event rows, counters and byte offset together. If the process dies mid-batch,
  SQLite rolls it back and the next run reads from the previous committed byte.
  Changing the batch size is fine. Changing the input bytes or lateness budget
  requires a fresh database. The tests kill a writer between insert and commit
  to check recovery against an uninterrupted run.

## Limits

This is an offline replay of an immutable file, not a live or multi-source
ingestion service. It verifies the whole file on each restart, so the check is
linear in file size. The database keeps one row per distinct ID, including
late events, so disk space grows with the input. Invalid lines (including
ones over 4096 bytes) stop the current transaction rather than being skipped.
A corrected file needs a fresh database. The timeline is a snapshot, not an
external exactly-once delivery guarantee.

## Interview exercise

Run the demo in a fresh database with **499 ms** instead of 500. Before you
look, predict which event will disappear and why. Then add a test where two
IDs at the watermark arrive in reverse alphabetical order. Explain why
holding both at the boundary keeps the output stable.

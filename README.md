# Live Auction Server - CSC-334 Parallel & Distributed Computing, Project 2

A multithreaded TCP auction server: many bidders connect at once, watch items and place bids; the
highest valid bid wins when the item's deadline passes. Pure Python 3.10+ standard library
(matplotlib only for the charts).

> **Fill in before submitting:** `docs/HARDWARE_SPEC.md` (your CPU / RAM / GPU / OS - all `<<...>>`
> placeholders), the `[FILL]` items in `docs/DESIGN_NOTE.md`, and `docs/CONTRIBUTION_LOG.md`.

## Layout

```
auction/            the system
  protocol.py       length-prefixed JSON framing, safe non-blocking socket helpers
  core.py           items, bid rules, global / per-item locking, deadline + closing logic (no sockets)
  server.py         thread-per-connection server (+ writer thread per connection), CLI
  client.py         client library        audit.py   decision log used for verification
tools/
  interactive_client.py   text client             load_client.py   multi-process load generator
  race_test.py            100-clients-at-once     serial_reference.py   serial baseline / log replayer
  benchmark.py            global vs per-item lock, 10..200 clients, 5 repeats, median
  plot_results.py, make_report.py, make_transcript.py, detect_hardware.py
tests/              unittest suite (rules, deadlines, robustness, slow clients, race)
docs/               PROTOCOL.md  DESIGN_NOTE.md  HARDWARE_SPEC.md  CONTRIBUTION_LOG.md
                    VIVA_PREP.md  SUBMISSION_CHECKLIST.md
items.json          demo items (durations are seconds after server start)
results/            generated on your machine (see results/README.md)
```

## Requirements and set-up

* Python 3.10 or newer (`python3 --version`). Linux or WSL2 recommended (as in the lab manual); it also runs on Windows/macOS.
* `pip install -r requirements.txt` (only needed for the charts).

## Quick start (two terminals)

```bash
# terminal 1 - server with the demo items (item 1 closes 2 minutes after start)
python3 -m auction.server --port 8888

# terminal 2 and 3 - two bidders
python3 tools/interactive_client.py --port 8888 --user alice
python3 tools/interactive_client.py --port 8888 --user bob
```
Inside a client: `items`, `watch 1`, `bid 1 100`, `raw {"type":"NOPE"}` (to see an error), `quit`.
Windows (PowerShell): replace `python3` with `py -3`.

Useful server options: `--lock-mode item|global`, `--items-file my.json`, `--demo-items 10 --duration 600`,
`--host 0.0.0.0` (LAN), `--audit-log audit.jsonl`, `--idle-timeout`, `--max-connections`. See `--help`.

## Reproduce everything (tests, race test, transcript, benchmark, charts, report)

```bash
bash run_all.sh           # full run, typically several minutes   (or:  make all)
bash run_all.sh --quick   # fast smoke test of the whole pipeline
```
or step by step (these work on Windows too):

```bash
python3 -m unittest discover -s tests -v          # all tests
python3 tools/race_test.py --save                 # 100 clients, same instant, exactly one winner
python3 tools/make_transcript.py                  # client session with error cases
python3 tools/benchmark.py                        # 10/50/100/200 clients x {global, item} x 5 repeats
python3 tools/plot_results.py                     # charts
python3 tools/make_report.py                      # results/REPORT.md
python3 tools/serial_reference.py audit.jsonl     # verify any audit log from a server run
```
Manual load test against a running server: `python3 tools/load_client.py --port 8888 --clients 100 --bids 100`.

## How the requirements are met (details in `docs/SUBMISSION_CHECKLIST.md`)

* **Atomic bids:** each bid is decided inside the item's lock; the clock is read inside the lock.
* **Slow watchers:** producers only `put_nowait` on a bounded per-client queue; a separate writer thread sends. Frozen clients are dropped, others are unaffected.
* **Closing:** a closer thread (and any late bid / watch / list) closes an item exactly once and announces the winner exactly once.
* **Two locking strategies:** `--lock-mode global` (one lock for everything) vs `item` (one lock per item), compared by `tools/benchmark.py`.
* **Serial baseline and correctness check:** `tools/serial_reference.py` replays the server's audit log with an independent single-threaded implementation of the rules; the benchmark runs it after *every* run, and the race test and the tests use it too. `--lock-mode global` is the fully serialised performance baseline.

## Things to know (honest notes)

* **`--crit-delay-ms` is a simulation.** With 0 (default) nothing is simulated. With N > 0 every accepted bid sleeps N ms inside its lock to model a durable write; the benchmark labels these scenarios `crit<N>ms`. Under CPython the GIL means that with 0 ms the two lock modes may perform alike - report whatever your numbers show.
* **Extra writer thread per connection** on top of the one reader thread - needed so no lock is ever held across a network send. Explained in the design note.
* **Timer resolution:** on older Windows/Python versions `time.sleep(0.001)` can take ~15 ms, which distorts the `crit1ms` scenario. Prefer Linux/WSL2 for the benchmark.
* **Benchmarks run server and load generator on one machine** (loopback); they compete for CPU. Close other programs, use the same machine for every run, and state its hardware.
* **Limitations:** no authentication (a user name is only a label), no persistence (state is lost on restart), no TLS, no rate limiting of well-formed requests, at most 500 connections by default.

## Live demo script (5 minutes)

1. `python3 -m auction.server --port 8888` and two interactive clients (alice, bob); watch item 1; show bid, outbid, equal-bid refusal, `already_highest`.
2. Provoke errors: `raw {"type":"NOPE"}`, `bid 1 10.5` (use `raw`), bid before login.
3. `python3 tools/race_test.py` - show "exactly one winner".
4. `python3 tools/load_client.py --port 8888 --clients 100 --bids 50` - show throughput and p95.
5. Show `results/chart_*.png` and explain the lock comparison.

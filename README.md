# Live Auction Server — High-Concurrency TCP Bidding Engine

A multithreaded, fault-tolerant TCP auction server built in **pure Python 3.10+ standard library** (`matplotlib` optional for benchmark charts). Designed to handle hundreds of concurrent bidders, enforce strict atomic bid ordering, isolate slow or frozen clients, and verify every decision against an independent single-threaded correctness oracle.

---

## Key Engineering Highlights & Verified Metrics

| Metric / Guarantee | Verified Result | Source |
|---|---|---|
| **Peak Throughput** | **1,763 ops/s** median (10 clients, `5.22 ms` p50 / `8.86 ms` p95) | [benchmark_summary.md](results/benchmark_summary.md) |
| **Lock Granularity Gain (`crit1ms`)** | Up to **1.48×** throughput over global lock at 50 clients (`1,038` vs `702 ops/s`) | [REPORT.md](results/REPORT.md) |
| **GIL Transparency (`crit0ms`)** | `1.00×–1.05×` ratio with 0 ms critical section, empirically isolating GIL impact | [DESIGN_NOTE.md](docs/DESIGN_NOTE.md) |
| **Correctness Under Load** | **80 / 80** benchmark runs (**360,000** bid decisions) passed serial audit replay; **0** errors | [REPORT.md](results/REPORT.md) |
| **Concurrency Race Test** | **20 / 20** rounds with **100 simultaneous clients** → **1 exact winner** per round | [race_test_output.txt](results/race_test_output.txt) |
| **Automated Test Suite** | **37 / 37** unit, integration, and robustness tests passing (WSL2 / Linux) | [test_output.txt](results/test_output.txt) |

---

## Architecture & Design Decisions

* **Custom Length-Prefixed TCP Protocol:** 4-byte big-endian (`!I`) frame header + UTF-8 JSON payload with strict integer validation, `req` correlation IDs, and strike-based protocol error handling ([docs/PROTOCOL.md](docs/PROTOCOL.md)).
* **Atomic State & Deadline Enforcement:** Every bid and deadline check (`t_rel < deadline`) runs inside `with item.lock:` in [auction/core.py](auction/core.py), making check-then-act atomic and guaranteeing `AUCTION_CLOSED` is broadcast **exactly once**.
* **Slow-Client Isolation:** Each connection uses a **reader thread** and a **writer thread** ([auction/server.py](auction/server.py)). Producers only `put_nowait` onto a bounded 256-message queue—never holding a lock across network I/O. Frozen or silent clients are dropped via `select()`-based non-blocking timeouts.
* **Lock Granularity Comparison:** Supports `--lock-mode item` (per-item locks) and `--lock-mode global` (single-lock baseline) for controlled benchmarking.
* **Independent Correctness Oracle:** Every server decision is logged to JSONL and replayed single-threaded by [tools/serial_reference.py](tools/serial_reference.py) to prove linearizability.

---

## Quick Start

**Requirements:** Python 3.10+ (Linux or WSL2 recommended; `pip install -r requirements.txt` only if regenerating charts).

```bash
# 1. Start the server (loads 5 demo items from items.json)
python3 -m auction.server --port 8888

# 2. Connect bidders in separate terminals
python3 tools/interactive_client.py --port 8888 --user alice
python3 tools/interactive_client.py --port 8888 --user bob
```

Inside a client: `items` · `watch 1` · `bid 1 100` · `raw {"type":"NOPE"}` *(test error handling)* · `quit`

---

## Reproduce Tests & Benchmarks

```bash
bash run_all.sh                                  # Full pipeline: tests, race test, benchmarks, charts, report
bash run_all.sh --quick                          # Fast smoke test
```

Or run individual components:
```bash
python3 -m unittest discover -s tests -v         # 37 unit, integration & robustness tests
python3 tools/race_test.py --save                # 100-client simultaneous race test
python3 tools/load_client.py --port 8888 --clients 100 --bids 50
python3 tools/benchmark.py                       # 10/50/100/200 clients x {global, item} x 5 repeats
```

---

## Project Structure

```text
auction/
  protocol.py             Length-prefixed JSON framing & non-blocking select() socket helpers
  core.py                 Thread-safe AuctionHouse, atomic bid rules, global/per-item locks
  server.py               Multithreaded TCP server (reader + writer threads, closer thread)
  client.py & audit.py    Client library & JSONL decision audit logger
tools/
  interactive_client.py   CLI bidder client with async notification listener & heartbeat
  load_client.py          Multi-process load generator (10–200+ concurrent clients)
  race_test.py            100-client simultaneous tie-breaking & race verifier
  serial_reference.py     Independent single-threaded audit-log replayer (correctness oracle)
  benchmark.py            Automated benchmark runner, plotter, and report generator
tests/                    37 unit, integration, concurrency, and robustness tests
docs/                     PROTOCOL.md · DESIGN_NOTE.md · HARDWARE_SPEC.md · VIVA_PREP.md
results/                  Measured CSVs, charts, transcripts, race output, and REPORT.md
```

---

## Documentation

* **Wire Protocol Specification:** [docs/PROTOCOL.md](docs/PROTOCOL.md)
* **Architecture & Trade-off Analysis:** [docs/DESIGN_NOTE.md](docs/DESIGN_NOTE.md)
* **Full Benchmark & Correctness Report:** [results/REPORT.md](results/REPORT.md)
* **Hardware Environment:** [docs/HARDWARE_SPEC.md](docs/HARDWARE_SPEC.md)

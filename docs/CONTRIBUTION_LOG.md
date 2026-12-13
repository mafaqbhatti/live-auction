# Contribution log (signed by all team members)

Project 2 - Live Auction Server - CSC-334

| | Partner A | Partner B | Partner C |
|---|---|---|---|
| Name | M Afaq Bhatti | Abdullah Tanveer | Abdul Moiz Usman |
| Registration no. | SP23-BCS-046 | SP23-BCS-006 | SP23-BCS-003 |
| Primary responsibility | Protocol, server core & concurrency: length-prefixed JSON framing, reader/writer connection threads, `global` vs `item` locking, atomic bid validation, idempotent deadline closing, audit logging | Clients, verification & test suite: client library, interactive CLI client, watcher notifications, serial reference log replayer, unit/integration/robustness tests | Load testing, benchmarking & reporting: multi-process load generator, 100-client race test, `crit0ms`/`crit1ms` benchmark suite, charts, transcript & report generation |

| Date | Who | What was done | Files / area |
|---|---|---|---|
| 2026-12-13 | All | Protocol specification and message table | `docs/PROTOCOL.md`, `items.json` |
| 2026-12-13 | M Afaq Bhatti (A) | Framing, server connection threads, locking (`global`/`item`), atomic bids, closer thread, audit log | `auction/protocol.py`, `auction/core.py`, `auction/server.py`, `auction/audit.py` |
| 2026-12-13 | Abdullah Tanveer (B) | Client library, interactive bidder CLI, serial baseline replayer, and test suite (37 tests) | `auction/client.py`, `tools/interactive_client.py`, `tools/serial_reference.py`, `tests/` |
| 2026-12-13 | Abdul Moiz Usman (C) | Multi-process load generator, race test, benchmark runner, charts, transcript & report scripts | `tools/load_client.py`, `tools/race_test.py`, `tools/benchmark.py`, `tools/plot_results.py`, `tools/make_report.py`, `tools/make_transcript.py`, `run_all.sh` |
| 2026-12-13 | All | WSL2 Ubuntu-22.04 full benchmark execution, hardware spec, and design note analysis | `docs/HARDWARE_SPEC.md`, `docs/DESIGN_NOTE.md`, `results/REPORT.md` |

Work done together: protocol table, comparison of locking choices, design note, and viva/demo preparation.

## Sources and tools used

* Python 3.10 standard library (`socket`, `threading`, `multiprocessing`, `queue`, `json`, `unittest`) and `matplotlib` for benchmark charts.
* WSL2 Ubuntu 22.04.5 LTS environment for running tests, race tests, and benchmarks.

## Declaration

We confirm the above is accurate and that each of us can explain the whole system.

Partner A (M Afaq Bhatti): ______________________  Date: ____________

Partner B (Abdullah Tanveer): ____________________  Date: ____________

Partner C (Abdul Moiz Usman): ____________________  Date: ____________

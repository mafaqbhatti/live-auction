# Requirement → evidence map (handout, Project 2 + sections 4-6)

| Handout requirement | Where it is satisfied |
|---|---|
| 1. Message protocol over TCP, length-prefixed, ≥ login, list items, watch, bid, bid update, auction closed, error replies; **as a table** | `docs/PROTOCOL.md`, `auction/protocol.py` |
| 2. Multithreaded server, thread per connection, shared state; every bid validated and applied atomically | `auction/server.py`, `auction/core.py` (`place_bid`) |
| 3. Notify every watcher; slow/frozen/dead watcher must not delay others | bounded queue + writer thread (`server.py`); test `test_frozen_watcher_cannot_delay_other_clients` |
| 4. Close at deadline, announce winner exactly once, refuse later bids | `core.py` `_expire_locked`, closer thread; tests in `test_core.py` and `test_server_integration.py` |
| 5. Interactive client + load-generating client (10, 50, 100+ bidders, scripted mix) | `tools/interactive_client.py`, `tools/load_client.py` |
| 6. Race test (100 clients, same amount, same instant → exactly one wins) | `tools/race_test.py` → `results/race_test_output.txt` |
| 6. Bids per second and response time (median and p95) for different client counts | `tools/benchmark.py` → `results/benchmark_*.csv/.md`, charts, `results/REPORT.md` |
| Decision: lock granularity supported by measurements | `--lock-mode global|item`, benchmark compares both |
| Decision: define "first" for ties; detect/drop dead clients (timeouts, heartbeats) | `docs/DESIGN_NOTE.md` §4, `docs/PROTOCOL.md` (keep-alive) |
| Decision: safe reading (partial, oversized, malformed) and behaviour on bad input | `protocol.py`, `server.py` header, `tests/test_server_robustness.py` |
| Decision: deadline check and bid at the closing instant | `core.py` header rule 2, `test_core.py` boundary test |
| Explain why Python threads are still a good choice despite the GIL | `docs/DESIGN_NOTE.md` §3, `docs/VIVA_PREP.md` Q4 |
| Serial/CPU baseline + correctness check against it, incl. an awkward input | `tools/serial_reference.py` (replays the audit log); awkward inputs: byte-at-a-time reads, 4096/4097-byte frames, NaN/float/bool fields, deep-nested JSON, RST disconnects |
| Benchmark honestly: ≥ 5 runs, median, same machine, hardware stated | `benchmark.py --repeats 5` (default); fill `docs/HARDWARE_SPEC.md` |
| Source code, Makefile/run script, README with exact commands | whole repo, `Makefile`, `run_all.sh`, `README.md` |
| Benchmark table and chart | `results/benchmark_summary.md`, `results/chart_*.png` |
| One-page design note (parallel design chosen, alternatives rejected, bottleneck, trade-offs) | `docs/DESIGN_NOTE.md` (fill the **[FILL]** items) |
| Contribution log signed by both partners | `docs/CONTRIBUTION_LOG.md` (fill in) |
| Protocol table + client-session transcript including an error case | `docs/PROTOCOL.md`, `results/client_session_transcript.txt` |
| Load-test results for ≥ 3 client counts + comparison of two locking strategies | benchmark default: 10 / 50 / 100 / 200 clients × {global, item} |
| Race test output showing exactly one winner | `results/race_test_output.txt` |
| 5-minute live demo + viva | `docs/VIVA_PREP.md`; demo commands in `README.md` §"Live demo" |
| Private Git repo, no secrets/IPs in code | `.gitignore` provided; code only uses 127.0.0.1 and ports given on the command line |

## Before you submit
- [ ] Run `bash run_all.sh` (or the commands in README) on YOUR machine so every file in `results/` is yours.
- [ ] Fill `docs/HARDWARE_SPEC.md`, the **[FILL]** items in `docs/DESIGN_NOTE.md`, and `docs/CONTRIBUTION_LOG.md`.
- [ ] Read the code until each of you can explain every file; check your university's rules on AI assistance and declare it in the contribution log if required.
- [ ] `git log` shows commits from both partners.

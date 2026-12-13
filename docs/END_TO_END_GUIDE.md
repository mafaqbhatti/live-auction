# End-to-End Engineering Guide — Live Auction Server

> **Audience:** Anyone joining the project or preparing for the demo/viva who wants the complete picture in one place: what the system does, how every layer works from TCP bytes to benchmark charts, and how to run the entire pipeline.

---

## 1. What This Project Is

**Live Auction Server** is a multithreaded TCP auction engine in pure Python 3.10+ (`matplotlib` is used only for plotting benchmark charts). Multiple bidders connect concurrently, subscribe to ("watch") items, and place bids. When an item's deadline expires, the auction closes **exactly once** and notifies all watchers of the winner.

The project also includes:
- A **serial correctness oracle** (`tools/serial_reference.py`) that replays the server's append-only audit log single-threaded to prove every concurrent run produced a valid serializable history.
- A **100-client race test** (`tools/race_test.py`) that fires simultaneous bids at the same instant to verify at most one winner.
- A **multi-process load & lock-granularity benchmark** (`tools/benchmark.py`) comparing `--lock-mode global` (one lock for the entire server) vs `--lock-mode item` (one lock per item) across 10, 50, 100, and 200 clients.

---

## 2. System Architecture

```mermaid
flowchart LR
    C1["Bidder / Load Client"] <-->|"4-byte !I + JSON"| R1["Reader Thread (conn-r)"]
    W1["Writer Thread (conn-w)"] -->|"non-blocking send_all"| C1
    R1 -->|"with item.lock:"| CORE["AuctionHouse (auction/core.py)"]
    CORE -->|"put_nowait (256-item queue)"| Q1["Watcher Outbound Queue"]
    Q1 --> W1
    CORE -->|"non-blocking SimpleQueue"| AUDIT["AuditLog (background thread)"]
    CLOSER["Closer Thread"] -->|"deadline check under item.lock"| CORE
```

### Layer-by-Layer Breakdown

| Layer | File(s) | Responsibility |
|---|---|---|
| **Wire Protocol** | [auction/protocol.py](file:///d:/live-auction/auction/protocol.py) | Length-prefixed framing (`4`-byte big-endian `!I` header + UTF-8 JSON object). Client messages capped at `4096` bytes (`MAX_CLIENT_MESSAGE`); server replies capped at `1 MiB` (`MAX_SERVER_MESSAGE`). All sockets are **non-blocking** and driven by `select()` in `0.5 s` slices so reader and writer threads never overwrite each other's socket timeouts. |
| **Core State & Locking** | [auction/core.py](file:///d:/live-auction/auction/core.py) | Pure business logic with **zero socket imports**. Holds `AuctionHouse` and `Item` objects. Supports `lock_mode="global"` (one shared `threading.Lock`) and `lock_mode="item"` (one `threading.Lock` per item). |
| **TCP Server** | [auction/server.py](file:///d:/live-auction/auction/server.py) | Manages accept loop (`max_connections=500`), closer thread, and per-connection `reader` + `writer` threads. Enforces `login_timeout=10s`, `idle_timeout=30s`, `msg_timeout=5s` (slow-loris protection), `send_timeout=5s` (frozen-client protection), and `max_strikes=5` on malformed inputs. |
| **Audit Log** | [auction/audit.py](file:///d:/live-auction/auction/audit.py) | Append-only JSONL log written by a dedicated background thread (`queue.SimpleQueue`) so disk I/O never blocks inside an item lock. |
| **Client Library** | [auction/client.py](file:///d:/live-auction/auction/client.py) | Reusable client helper handling framing, request correlation (`req` IDs), background reader for async `BID_UPDATE` / `AUCTION_CLOSED` notifications, and `PING` keep-alives. |
| **Tools & Verification** | `tools/` | `interactive_client.py`, `load_client.py`, `race_test.py`, `serial_reference.py`, `benchmark.py`, `plot_results.py`, `make_report.py`, `make_transcript.py`, `detect_hardware.py`. |
| **Test Suite** | `tests/` | 37 `unittest` cases covering rules, closing boundaries, concurrency, framing edge cases (1-byte-at-a-time reads, oversized frames), slow/frozen watchers, and abrupt disconnects. |

---

## 3. How Concurrency & Correctness Work

1. **Atomic Check-Then-Act**: Every bid is validated and applied inside `with item.lock:`. Two threads cannot both pass the "am I higher than `current_bid`?" check.
2. **Clock Read Inside the Lock**: `t_rel = clock() - t0` is read *inside* `with item.lock:`. A bid arriving at the closing instant is accepted iff `t_rel < item.deadline` when it acquires the lock; otherwise it is rejected with `auction_closed`.
3. **Idempotent Closing (`_expire_locked`)**: Whether the background closer thread, a late `BID`, `WATCH`, or `LIST_ITEMS` notices the deadline first, `_expire_locked` flips `OPEN -> CLOSED` and broadcasts `AUCTION_CLOSED` once inside the lock.
4. **Slow-Client Isolation**: Producers never call `socket.send()` while holding a lock. They call `enqueue_raw()` (`queue.put_nowait` onto a bounded `256`-message queue). If a client freezes and its queue fills or `send_all()` hits `send_timeout=5s`, only that client is dropped.
5. **No Lock-Ordering Deadlocks**: No code path ever acquires two item locks simultaneously.
6. **GIL vs Lock Granularity**: Because Python threads release the GIL during `select`/`recv`/`send`, threads work well for I/O. Under `crit0ms` (microsecond critical sections), the GIL serializes Python bytecode so `global` and `item` locks perform similarly (`1.00x–1.05x`). Under `crit1ms` (simulating a `1 ms` durable write inside the lock), `item` locking outperforms `global` locking (`1.11x–1.48x` on this 4-core machine).

---

## 4. End-to-End Lifecycle of a `BID`

1. Client encodes `{"type": "BID", "item_id": 1, "amount": 150, "req": 7}` with a 4-byte big-endian length prefix and sends it over TCP.
2. Server's `conn-r` (reader) thread reads the frame via `recv_exact()` (with `msg_timeout=5s`), validates JSON types and bounds.
3. Reader calls `AuctionHouse.place_bid()`, acquiring `item.lock`.
4. Inside `item.lock`:
   - Checks `t_rel < item.deadline` (if expired, closes item and returns `auction_closed`).
   - Checks `user != item.high_bidder` (`already_highest`) and `amount >= item.min_next_bid()` (`too_low`).
   - Updates `current_bid`, `high_bidder`, `bid_count`, and `decisions`.
   - Records the decision to `AuditLog` (non-blocking `SimpleQueue.put`).
   - Builds `BID_UPDATE` bytes and calls `enqueue_raw()` (`put_nowait`) on every watcher's queue.
5. Reader releases `item.lock` and queues `BID_ACCEPTED` (or `BID_REJECTED`) to the bidder's outbound queue.
6. Each watcher's `conn-w` (writer) thread drains its queue and sends the framed bytes to its socket.

---

## 5. How to Run & Test the Whole Pipeline (WSL2 Ubuntu 22.04)

Run these commands inside **WSL `Ubuntu-22.04`** (from `/mnt/d/live-auction`):

### A. One-Command Full Pipeline (Tests + Race + Transcript + 80-Run Benchmark + Charts + Report)
```bash
cd /mnt/d/live-auction
bash run_all.sh
```
*(Takes ~12 minutes on this laptop. For a fast ~1-minute smoke test of the entire pipeline, run `bash run_all.sh --quick`.)*

### B. Step-by-Step Commands (Run Individual Stages)
```bash
cd /mnt/d/live-auction

# 1. Run all 37 unit, integration, and robustness tests
python3 -m unittest discover -s tests -v

# 2. Run the 100-client simultaneous race test (global & item locks, 20 rounds each)
python3 tools/race_test.py --save

# 3. Generate a sample client session transcript (including error cases)
python3 tools/make_transcript.py

# 4. Run the full benchmark (10/50/100/200 clients x global/item x 5 repeats x crit0ms/crit1ms)
python3 tools/benchmark.py          # or add --quick for fast run

# 5. Generate PNG charts from benchmark CSVs
python3 tools/plot_results.py

# 6. Generate results/REPORT.md
python3 tools/make_report.py
```

### C. Live Interactive Demo (3 Terminals in WSL)
```bash
# Terminal 1: start the server
python3 -m auction.server --port 8888 --audit-log audit.jsonl

# Terminal 2: bidder Alice
python3 tools/interactive_client.py --port 8888 --user alice

# Terminal 3: bidder Bob
python3 tools/interactive_client.py --port 8888 --user bob
```
Inside Alice/Bob's terminal, try:
`items` → `watch 1` → `bid 1 100` → `raw {"type":"NOPE"}` → `quit`.
Afterwards, verify the server's audit log against the serial reference:
```bash
python3 tools/serial_reference.py audit.jsonl
```

---

## 6. Where to Read More

- **Wire protocol table & error codes:** [docs/PROTOCOL.md](file:///d:/live-auction/docs/PROTOCOL.md)
- **Design choices, rejected alternatives & measured bottlenecks:** [docs/DESIGN_NOTE.md](file:///d:/live-auction/docs/DESIGN_NOTE.md)
- **Measured benchmark tables & race test results:** [results/REPORT.md](file:///d:/live-auction/results/REPORT.md)
- **Hardware specification:** [docs/HARDWARE_SPEC.md](file:///d:/live-auction/docs/HARDWARE_SPEC.md)
- **Viva / oral defense Q&A:** [docs/VIVA_PREP.md](file:///d:/live-auction/docs/VIVA_PREP.md)
- **Handout requirement-to-code map:** [docs/SUBMISSION_CHECKLIST.md](file:///d:/live-auction/docs/SUBMISSION_CHECKLIST.md)

# Live Auction Server — Complete Intern Onboarding Guide

Welcome to the team! If you read **only this single file**, you will understand every piece of how this project works, why it was built this way, and how to run, test, and explain it.

---

## 1. The 30-Second Picture (What Are We Building?)

Imagine an online auction house where **100+ people** connect at the same time, watch items, and shout bids. When an item's timer hits zero, the highest valid bidder wins.

It sounds simple until things go wrong in the real world:
1. **Two people bid \$100 at the exact same microsecond.** Who wins? If the code isn't careful, *both* could be told "you're the highest bidder!"
2. **One bidder's internet freezes.** If the server tries to send them an update and waits for their frozen connection, *every other bidder* gets stuck waiting too.
3. **Someone sends garbage data** (half a message, invalid JSON, or a 50 MB payload to crash the server). The server must drop or reject *only* that bad client and keep running for everyone else.
4. **An item's deadline arrives** at the exact same instant someone places a bid. The server must close the item **exactly once**, announce the winner **exactly once**, and reject any later bids.

This project solves all four problems in **pure Python 3.10+ standard library** (no frameworks, no external server libraries—just raw TCP sockets, threads, queues, and locks).

---

## 2. Your Map of the Repository

Every file has one clear job:

### Core System (`auction/`)
* **`auction/protocol.py`** — Defines the wire format (4-byte length + JSON) and safe non-blocking socket helpers (`recv_message`, `send_all`, `get_int`). Knows nothing about auctions.
* **`auction/core.py`** — The auction brain (`AuctionHouse`, `Item`, `place_bid`, `close_due`). Holds all items, enforces bid rules, manages locks (`global` vs `item`), and handles deadlines. Knows nothing about sockets or networking.
* **`auction/server.py`** — The TCP server (`AuctionServer`, `Connection`). Accepts connections, spawns reader/writer threads per client, runs the closer thread, and enforces timeouts and strike limits.
* **`auction/client.py`** — Reusable client library (`AuctionClient`) used by all client tools and tests.
* **`auction/audit.py`** — Background JSONL logger (`AuditLog`) that records every bid decision and closing to disk without blocking any bid thread.

### Tools & Verification (`tools/`)
* **`tools/interactive_client.py`** — A terminal chat-style client for humans (`items`, `watch 1`, `bid 1 100`, `quit`).
* **`tools/load_client.py`** — Multi-process load generator that simulates 10, 50, 100, or 200+ concurrent bidders placing a scripted mix of bids.
* **`tools/race_test.py`** — Fires 100 clients at the exact same instant with the exact same bid to prove **only 1 winner** is ever accepted.
* **`tools/serial_reference.py`** — An independent, single-threaded "truth checker" (correctness oracle). It replays the server's audit log from start to finish and verifies every single decision.
* **`tools/benchmark.py`**, **`plot_results.py`**, **`make_report.py`**, **`make_transcript.py`**, **`detect_hardware.py`** — Scripts that run the full benchmark suite, draw the charts, and generate `results/REPORT.md`.

### Tests, Docs, & Results
* **`tests/`** — 37 automated unit, integration, concurrency, and robustness tests.
* **`docs/`** — `PROTOCOL.md` (message table), `DESIGN_NOTE.md` (architecture & trade-offs), `HARDWARE_SPEC.md`, `VIVA_PREP.md`, `CONTRIBUTION_LOG.md`.
* **`results/`** — Real measured CSVs, PNG charts, race-test output, session transcript, and `REPORT.md`.
* **`items.json`** — The default 5 auction items loaded when you start the server.

---

## 3. How Messages Travel Over the Network (`auction/protocol.py`)

TCP is just a continuous stream of bytes—it does **not** know where one JSON message ends and the next begins. One `recv()` call might give you half a message, or two messages glued together.

### Length-Prefixed Framing
Every message in both directions looks like this:

```text
+-----------------------+-----------------------------------+
| 4 bytes (big-endian)  | N bytes of UTF-8 JSON object      |
| unsigned int N ("!I") | e.g. {"type":"BID","item_id":1...}|
+-----------------------+-----------------------------------+
```

1. **Read 4 bytes** using `_recv_exact(sock, 4)` (loops until all 4 bytes arrive, even if they arrive 1 byte at a time!).
2. **Check the size:** Clients are limited to `MAX_CLIENT_MESSAGE = 4096` bytes. If `N > 4096`, the server sends `ERROR too_large` and **immediately closes** the connection (because you can't safely skip an unknown giant stream).
3. **Read `N` bytes** for the JSON body.
4. **Validate strictly:** Must be valid UTF-8 JSON, must be a JSON object (`dict`), must have a string `type`, and numbers (`item_id`, `amount`) must be real integers (not floats, booleans, or strings).

### Non-Blocking Sockets + `select()`
All sockets are set to **non-blocking mode** and waited on with `select()`. Why? Because in Python, a socket only has *one* shared timeout setting. Since each client has a **reader thread** and a **writer thread** using the *same* socket, `select()` lets each thread track its own independent deadline without overwriting the other's timeout.

### Handling Bad Clients (The 5-Strike Rule)
* **Protocol mistakes** (bad JSON, unknown message type, missing fields, bad username) give the client an `ERROR` reply and **1 strike**. After **5 strikes** (`max_strikes = 5`), the server disconnects them (`too_many_errors`).
* **Business refusals** (bidding too low, bidding on an unknown item, bidding after close) are normal—they do **not** count as strikes.

---

## 4. Inside the Server (`auction/server.py`)

When you run `python3 -m auction.server --port 8888`, here are the threads running inside the server:

1. **Accept Thread (`_accept_loop`)**
   Waits for new TCP connections. Enforces `max_connections = 500` (if full, replies `ERROR server_busy` and closes). Otherwise, creates a `Connection` object and starts its two threads.
2. **Closer Thread (`_closer_loop`)**
   Wakes up right when the next item's deadline is due (or every 0.25s max) and calls `house.close_due()` so items close on time even if nobody is actively bidding.
3. **Per-Client Reader Thread (`_read_loop`)**
   Reads requests (`LOGIN`, `LIST_ITEMS`, `WATCH`, `UNWATCH`, `BID`, `PING`, `QUIT`), runs the auction logic, and queues replies.
   * Enforces `login_timeout = 10s` (must log in within 10s), `idle_timeout = 30s` (must send something—like `PING`—every 30s), and `msg_timeout = 5s` (once a message starts arriving, it must finish within 5s—stops "slow-loris" attacks).
4. **Per-Client Writer Thread (`_write_loop`)**
   The **only** thread allowed to call `send()` on that client's socket. It pulls bytes from a bounded queue (`out_queue_max = 256` messages) and sends them with `send_timeout = 5s`.

### Why Have a Separate Writer Thread? (Crucial Concept!)
Suppose Alice places a winning bid on Item 1. While holding Item 1's lock, the server notifies all watchers (Bob, Charlie, and Dave).
* **Bad design:** Loop over watchers and call `sock.send()` directly inside the lock. If Dave's laptop froze, `sock.send()` blocks—and **everybody waiting on Item 1 freezes too!**
* **Our design:** Inside the lock, we only call `watcher.enqueue_raw(bytes)` which uses `queue.put_nowait()`. It **never blocks**. If Dave's queue hits 256 messages (or his writer thread hits the 5s `send_timeout`), **only Dave is dropped** (`slow_dropped`). Alice, Bob, and Charlie never feel a thing.

---

## 5. The Auction Brain (`auction/core.py`)

`AuctionHouse` holds all `Item` objects. Every bid goes through `place_bid(user, item_id, amount)`:

```python
with item.lock:
    t_rel = self._now()               # 1. Read clock INSIDE the lock
    self._expire_locked(item, t_rel)  # 2. Close item if deadline passed
    # 3. Check rules in strict order:
    #    - auction_closed?
    #    - user == item.high_bidder? (already_highest)
    #    - amount < min_next_bid?    (too_low -> also rejects equal ties!)
    # 4. Otherwise accept, update high_bidder/current_bid, broadcast BID_UPDATE
```

### Key Guarantees
* **Atomic Check-Then-Act:** Because checking the current bid and updating it happen inside `with item.lock:`, two threads can *never* both see `current_bid = 100` and both accept `105`.
* **Who Wins a Tie?** Whoever acquires `item.lock` first wins! The second bidder immediately sees the new `current_bid` and gets `BID_REJECTED (too_low)`.
* **Exact Deadline Boundary:** The clock is read *inside* the lock. If `t_rel >= item.deadline`, the item closes (`OPEN -> closed`) and the bid is refused (`auction_closed`).
* **Closing Exactly Once:** `_expire_locked()` is idempotent. Whether the Closer thread, a late `BID`, a `WATCH`, or a `LIST_ITEMS` notices the deadline first, the first one to grab the lock flips `OPEN -> closed`, broadcasts `AUCTION_CLOSED` once, and clears `item.watchers`.
* **No Deadlocks:** Code never holds two item locks at the same time, and never does network I/O while holding a lock.

### Lock Modes: `global` vs `item`
* `--lock-mode global`: Every item shares **one single `global_lock`**. Simple, but a bid on Item 1 blocks a bid on Item 5. Used as our **serialised lock baseline**.
* `--lock-mode item` *(default)*: Each item has its **own `threading.Lock()`**. Bids on Item 1 and Item 5 run in parallel, while bids on the same item stay strictly serialised.

---

## 6. Wait—Doesn't Python Have the GIL?

Yes! CPython's **Global Interpreter Lock (GIL)** allows only one thread to run Python bytecode at a time. So why are Python threads still a great choice here?
1. **The server is I/O-bound:** Threads spend most of their time waiting in `select()`, `recv()`, and `send()`—all of which **release the GIL**.
2. **Thread safety still needs locks:** The GIL only protects Python's internal memory; it does **not** make `if amount >= min_next_bid: current_bid = amount` atomic! A thread switch can still happen between the `if` and the assignment, so `item.lock` is mandatory.
3. **What the benchmarks proved:**
   * With `0 ms` work inside the lock (`crit0ms`), `item` vs `global` throughput is almost identical (**1.00×–1.05×**) because critical sections take microseconds and the GIL serialises bytecode anyway.
   * When we simulate a `1 ms` durable write inside the lock (`crit1ms`, where `time.sleep(0.001)` releases the GIL), `item` locking beats `global` locking by up to **1.48×** (**1,038 ops/s** vs **702 ops/s** at 50 clients) because different items wait in parallel!
4. **Why `load_client.py` uses `multiprocessing`:** The load generator runs in **4 separate OS processes** so it doesn't share a GIL with the server and can genuinely hammer the server from multiple CPU cores.

---

## 7. How Clients & Notifications Work (`auction/client.py`, `tools/interactive_client.py`)

When you're watching Item 1, the server can push `BID_UPDATE` or `AUCTION_CLOSED` to you at *any* moment—even right while you are waiting for a `LIST_ITEMS` or `BID` reply.

* **Correlation ID (`req`):** Whenever a client sends a request, it can attach `"req": 3`. The server copies `"req": 3` into the direct reply (`BID_ACCEPTED`, `ITEMS`, `ERROR`). Server-pushed notifications (`BID_UPDATE`, `AUCTION_CLOSED`) **never** carry `req`. That's how `AuctionClient.request()` tells them apart!
* **Interactive Client:** Runs a background `reader()` thread (prints live `[update]` and `[closed]` messages immediately) and a background `heartbeat()` thread (sends `PING` every 8 seconds so the server doesn't drop you for being idle; automatic `PONG`s are silently ignored so your screen stays clean).

---

## 8. How We Prove Everything Is Correct

1. **Audit Log + Serial Reference (`auction/audit.py` + `tools/serial_reference.py`)**
   Inside `item.lock`, every bid decision (`n = 1, 2, 3...`) and closing is pushed to a non-blocking queue and written by a background thread to a `.jsonl` file. After a run, `serial_reference.py` (which does **not** import `auction.core`) replays that log single-threaded and checks that every single accept/reject/close matches the rules.
   * **Verified result:** **80 / 80** benchmark runs (**360,000** bid decisions) passed with **0** violations.
2. **100-Client Race Test (`tools/race_test.py`)**
   Connects 100 clients, holds them at a barrier, and releases them at the exact same instant to bid the exact same amount (`500`).
   * **Verified result:** **20 / 20** rounds passed in both `item` and `global` modes—**exactly 1 accepted, 99 rejected**.
3. **37-Test Suite (`tests/`)**
   Tests bid rules, deadline boundaries, byte-at-a-time partial reads, slow-loris timeouts, oversized frames, 5-strike disconnects, abrupt socket resets, and frozen watchers not delaying other clients.
   * **Verified result:** **37 / 37** pass on Linux/WSL2. *(Note: On native Windows, `test_http_garbage_is_refused` can hit `WinError 10054` due to Windows TCP sending a `RST` when closing a socket with unread bytes; always run the full suite/benchmarks in WSL2 or Linux.)*

---

## 9. Cheat Sheet: Commands to Run Everything

*(In WSL2 Ubuntu 22.04, navigate to `/mnt/d/live-auction`; on Windows, use `python` instead of `python3`.)*

```bash
# 1. Start the server
python3 -m auction.server --port 8888

# 2. Connect interactive clients (in separate terminals)
python3 tools/interactive_client.py --port 8888 --user alice
python3 tools/interactive_client.py --port 8888 --user bob
# Inside client: items | watch 1 | bid 1 100 | raw {"type":"NOPE"} | quit

# 3. Run all 37 automated tests
python3 -m unittest discover -s tests -v

# 4. Run the 100-client simultaneous race test
python3 tools/race_test.py

# 5. Run a 100-client load test against a running server
python3 tools/load_client.py --port 8888 --clients 100 --bids 50

# 6. Reproduce the full benchmark + charts + report
bash run_all.sh
```

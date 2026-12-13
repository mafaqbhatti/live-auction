# Design note (Appendix A) - Live Auction Server

Team: <<NAME_A, NAME_B>> | Hardware: see `docs/HARDWARE_SPEC.md` | Everything in **[FILL]** brackets is a number or sentence you must take from YOUR benchmark run (`results/REPORT.md`).

## 1. Design chosen
A TCP server with a **reader thread per connection** and one **writer thread per connection**. All auction state lives in `AuctionHouse` (`auction/core.py`). A bid is validated and applied inside `with item.lock:` so check-then-act is atomic; the clock is read *inside* that critical section, so a bid is accepted only if `t < deadline` at the moment it owns the lock. Notifications are built inside the critical section but only `put_nowait`-ed onto each watcher's bounded queue (256 messages); the watcher's own writer thread does the socket send. Closing is idempotent (`OPEN→CLOSED` flips under the lock and broadcasts in the same critical section), so the winner is announced exactly once whether the closer thread, a late bid or a `LIST_ITEMS` notices the deadline first. Every decision is appended to an audit log, which `tools/serial_reference.py` replays single-threaded as the correctness baseline.

## 2. Alternatives rejected
* **One global lock only** - simplest, but serialises bids on unrelated items. Kept as `--lock-mode global`, the serial baseline for the measurements.
* **Single-threaded event loop (select/asyncio)** - needs no locks, but one slow handler or CPU-heavy validation stalls everybody, and the brief asks for thread-per-connection.
* **multiprocessing** - would escape the GIL, but auction state is shared and must be updated atomically; that needs IPC or a manager process, which costs more than the work being protected.
* **Blocking `send()` to each watcher inside the lock** - a frozen client would hold the lock and stall every bidder.
* **Ordering ties by client or arrival timestamp** - client clocks cannot be trusted and read-order differs from lock-order; only lock order is atomic and verifiable.

## 3. Why threads are still right despite the GIL
The server is I/O-bound: threads spend their time blocked in `select/recv/send`, which release the GIL. Critical sections are a few dictionary updates. The GIL does **not** make bids atomic (a thread switch can happen between the check and the update), so the locks are still required. What the GIL does limit is pure-CPU scaling, which is why the load generator runs in separate *processes* and why finer locking only pays off when a critical section waits (see §5).

## 4. Decisions
* **"First" for equal bids:** the bid that obtains the item lock first (per-item decision number `n` in the audit log). An equal bid arriving later is refused (`too_low`).
* **Bid at the closing instant:** accepted iff `clock() - start < deadline` *when read inside the lock*; at or after the deadline it is refused `auction_closed`.
* **Reading safely:** 4-byte length prefix, `recv_exact` loop (partial reads), 4 KiB limit, 5 s to finish a started message, JSON object required, strict integer fields; 5 strikes then disconnect.
* **Dead / silent clients:** 10 s to log in, 30 s idle limit (clients `PING`), TCP keep-alive, 5 s send deadline, bounded outbound queue.

## 5. Bottleneck found and measured  **[FILL from results/REPORT.md]**
* With no simulated cost (`crit0ms`), per-item vs global lock throughput ratio was **[FILL]x–[FILL]x** at **[FILL]** clients, because **[FILL: e.g. critical sections are microseconds and the GIL already serialises bytecode]**.
* With a simulated 1 ms durable write inside the lock (`crit1ms`), the ratio was **[FILL]x–[FILL]x**; p95 latency at **[FILL]** clients fell from **[FILL] ms** (global) to **[FILL] ms** (per item).
* Throughput stopped growing at about **[FILL]** clients because **[FILL: e.g. single server process saturated one core / GIL / one hot item]**.
* Correctness under load: **[FILL]** of **[FILL]** runs passed the serial replay; race test: exactly one winner in **[FILL]/[FILL]** rounds.

## 6. Trade-offs accepted
Per-item locks give parallelism but need discipline (never hold two locks; I/O never under a lock). A writer thread doubles the thread count but isolates slow clients. Rejecting self-outbids and equal bids keeps rules simple at the cost of flexibility. No authentication or persistence: a user name is just an identity label, and state is lost on restart. More message types would mean more ways to send something unexpected, so the protocol has seven requests.

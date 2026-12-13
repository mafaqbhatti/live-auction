# Viva preparation - questions you should be able to answer (both partners)

The viva asks about the WHOLE system. Open the file named in brackets and be able to point at the lines.

**Concurrency and locking**
1. *Two bids arrive at the same instant - how do you stop both being "highest"?* The decision (read current bid, compare, update) is one critical section: `with item.lock:` in `AuctionHouse.place_bid` [auction/core.py]. The second thread waits, then sees the first bid and is refused `too_low`.
2. *Global lock vs per-item lock?* Global = every item shares ONE lock object (`lock_mode="global"`), so unrelated bids serialise. Per-item = each item owns a lock. Same-item bids are serialised either way; that is what correctness needs. Show your measured ratio [results/REPORT.md].
3. *Could your locks deadlock?* No code path holds two item locks; the stats lock is only taken inside an item lock, never the reverse; nothing blocking (network I/O) happens in a critical section [core.py header comment].
4. *The GIL makes Python threads run one at a time - why not just skip the locks?* The GIL switches threads between bytecodes, so check-then-act is not atomic (the mutation check in the race test proves it: with locks removed the race test fails). And why threads at all? The workload is I/O-bound; blocking `recv/send` release the GIL.
5. *Why did per-item locking show little/no gain in the `crit0ms` scenario?* Critical sections are microseconds and the GIL serialises bytecode anyway; the benefit appears when a critical section waits (`crit1ms`, which models a database write). Say this honestly; the `crit` scenario is labelled a simulation.

**Fairness, deadline, closing**
6. *Equal bids - who wins and how do you know who was first?* Whoever obtains the item lock first; recorded as decision number `n` in the audit log. Client timestamps are untrustworthy.
7. *A bid arrives exactly when the auction closes?* The clock is read inside the lock; accepted only if `t < deadline`. Otherwise `auction_closed`. Boundary tested in `tests/test_core.py`.
8. *How do you announce the winner exactly once?* `_expire_locked` flips `OPEN→CLOSED` and broadcasts in the same critical section; a second call finds status `CLOSED` and does nothing.

**Slow and bad clients**
9. *How does a frozen client not stall the others?* Producers never touch sockets: `enqueue_raw` does `put_nowait` onto a bounded queue; a writer thread sends with a 5 s deadline; a full queue or timeout drops that client only [server.py]. Test: `test_frozen_watcher_cannot_delay_other_clients`.
10. *Why a second (writer) thread when the brief says one thread per connection?* Notifications are generated while a lock is held; they must not block on the network. The reader thread still handles that connection's requests.
11. *Partial reads, oversized or malformed messages?* `_recv_exact` loops until all bytes arrive; length > 4096 → `too_large` and close; bad JSON/types → error + strike, 5 strikes → close [protocol.py, server.py].
12. *Why non-blocking sockets + select instead of `settimeout`?* A socket's timeout is shared state: reader and writer threads would overwrite each other's setting [protocol.py header].
13. *How do you detect a dead client?* Idle timeout + PING heartbeat, TCP keep-alive, send timeout, bounded queue.

**Correctness evidence**
14. *What is your serial baseline?* `tools/serial_reference.py`: an independent single-threaded re-implementation of the rules that replays the server's audit log and checks every decision, the closings and the final state. `--lock-mode global` is the fully serialised performance baseline.
15. *What does the race test prove and what does it not?* 100 clients bid the same amount at the same instant over real sockets → exactly one `BID_ACCEPTED`. It cannot prove absence of all races; it is evidence together with the audit replay and the mutation check (remove the lock → the test fails).

**Measurement**
16. *Why does throughput stop growing?* Use your numbers: one server process, GIL, load generator and server share the machine's cores, hot items.
17. *Why median of 5 runs, why a fresh server per run, why separate processes for the load generator?* Noise; no state carried over; the generator must not compete for one GIL with the server.
18. *What did you give up?* Authentication, persistence, per-IP rate limiting, TLS (see README "Limitations").

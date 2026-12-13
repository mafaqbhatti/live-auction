# End-to-End Guide — Live Auction Server

## What Problem This Project Solves (And Why We Built It)

Imagine a live online auction (like eBay) where 100 people are watching the same item and click **"Bid \$500"** at the exact same millisecond. If you build a naive server, several things go wrong immediately: two people might both be told *"You are the highest bidder!"*, a bid might sneak in after the timer hits zero, or one user with a slow or frozen internet connection might stall the server so nobody else gets updates. **We built this Live Auction Server to solve those exact concurrency and reliability problems.** It is a multithreaded TCP server in Python that handles hundreds of bidders at once, guarantees only one person can win a tie, closes auctions at the exact deadline, protects fast users from slow/broken clients, and proves its own correctness by replaying every decision through a single-threaded checker.

---

## 1. The Big Picture (How Everything Fits Together)

Think of the system like a busy auction room with a strict auctioneer:

```mermaid
flowchart LR
    B["Bidders (Clients)"] <-->|"Messages over TCP"| R["Reader Thread (1 per client)"]
    W["Writer Thread (1 per client)"] -->|"Sends updates safely"| B
    R -->|"Waits for Item Lock"| CORE["Auction Room (core.py)"]
    CORE -->|"Drops update in mailbox (max 256)"| Q["Client Mailbox (Queue)"]
    Q --> W
    CORE -->|"Writes receipt"| AUDIT["Audit Log (audit.py)"]
    CLK["Timer Thread (Closer)"] -->|"Closes item at deadline"| CORE
```

### The 6 Parts of the Codebase (Explained Simply)

1. **The Message Format ([auction/protocol.py](file:///d:/live-auction/auction/protocol.py))**
   - **What it does:** Computers send raw streams of bytes over the network, not neat messages. Sometimes half a message arrives, or two messages arrive glued together.
   - **How we solve it:** Every message starts with a **4-byte number** telling the receiver *"the next message is N bytes long"*, followed by `N` bytes of JSON text (like `{"type": "BID", "item_id": 1, "amount": 150}`).
   - **Safety limits:** Clients cannot send messages bigger than `4096` bytes (`4 KB`), and if a client sends half a message and goes silent for `5` seconds, we disconnect it so it cannot tie up the server.

2. **The Auction Brain & Rules ([auction/core.py](file:///d:/live-auction/auction/core.py))**
   - **What it does:** Holds all items, current highest bids, deadlines, and who is watching what. It has **no networking code** at all—just pure rules, which makes it easy to test.
   - **How it prevents race conditions (two people winning at once):** Every bid must grab a **lock** (`with item.lock:`) before checking the price or updating the winner. Think of a lock like a talking stick: only one thread can hold it at a time.
   - **How ties work:** If Alice and Bob both bid `$500` at the exact same instant, whoever grabs the lock first wins (`BID_ACCEPTED`). When the second person gets the lock a microsecond later, the price is already `$500`, so their bid is rejected (`too_low`).
   - **How deadlines work:** The server checks the clock **inside** the lock. If time is up when your thread gets the lock, your bid is refused (`auction_closed`). Even if nobody bids, a background **Closer Thread** wakes up at the deadline, flips the item from `open` to `closed`, and announces the winner **once**.

3. **The Network Server ([auction/server.py](file:///d:/live-auction/auction/server.py))**
   - **What it does:** Listens for incoming TCP connections (up to `500` clients at once).
   - **Why each client gets TWO threads (Reader + Writer):**
     - **Reader thread:** Listens to what the client is asking (`LOGIN`, `WATCH`, `BID`, `PING`, `QUIT`).
     - **Writer thread:** Sends replies and live `BID_UPDATE` notifications back to the client.
     - **Why not just one thread?** Suppose a client's Wi-Fi freezes. If the server tried to `send()` a notification to that frozen client while holding the item lock, **every other bidder in the room would freeze too**. Instead, the auction core just drops the message into that client's bounded mailbox (`256`-message queue) using `put_nowait()` (which never waits). The client's own Writer thread handles sending it. If the mailbox fills up or sending takes more than `5` seconds, we drop only that slow client.
   - **Bad input protection:** If a client sends garbage JSON or unknown commands, they get an `ERROR` and a "strike". After `5` strikes (`max_strikes`), they are kicked out.

4. **The Receipt Book / Audit Log ([auction/audit.py](file:///d:/live-auction/auction/audit.py) + [tools/serial_reference.py](file:///d:/live-auction/tools/serial_reference.py))**
   - **What it does:** Every single bid decision (accepted or rejected) and every auction close is recorded in order as a JSON line in an audit log (written on a separate background thread so disk writes never slow down bidding).
   - **Why it matters:** How do you *prove* a multithreaded server didn't make a mistake under heavy load? After a run finishes, `serial_reference.py` reads the audit log from top to bottom in a simple single-threaded loop and checks that every single decision followed the auction rules. In our benchmark, **all 80 runs (360,000 bid decisions) passed 100%**.

5. **The Clients ([auction/client.py](file:///d:/live-auction/auction/client.py), [tools/interactive_client.py](file:///d:/live-auction/tools/interactive_client.py))**
   - **What it does:** `interactive_client.py` lets you connect from a terminal as a human bidder, type commands like `items`, `watch 1`, `bid 1 100`, and see live updates whenever someone else bids.

6. **Testing & Benchmarking Tools (`tests/` and `tools/`)**
   - **`tests/`:** 37 automated tests checking bid rules, exact deadline boundaries, 100-client races, 1-byte-at-a-time network packets, oversized packets, frozen clients, and abrupt disconnects.
   - **`tools/race_test.py`:** Fires 100 clients at the exact same instant (using a barrier) across 20 rounds to prove only 1 winner is ever chosen.
   - **`tools/benchmark.py` + `tools/plot_results.py`:** Tests 10, 50, 100, and 200 clients (5 repeats each) comparing two locking designs.

---

## 2. Step-by-Step: What Happens When You Place a Bid?

Suppose Alice types `bid 1 150`:

1. Alice's client sends `{"type": "BID", "item_id": 1, "amount": 150}` with a 4-byte length header over TCP.
2. The server's **Reader thread** for Alice reads those bytes safely, checks that `1` and `150` are valid integers, and calls `AuctionHouse.place_bid()`.
3. `place_bid()` waits for **Item 1's lock**.
4. Once Alice's thread holds the lock:
   - It checks the current time against Item 1's deadline.
   - It checks that Alice isn't already the highest bidder and that `150` beats the current bid by at least `min_increment`.
   - It updates Item 1's `current_bid = 150` and `high_bidder = "alice"`.
   - It logs the decision to the **Audit Log** queue.
   - It drops a `BID_UPDATE` message into the **outbound queue** of every client watching Item 1.
5. The thread releases Item 1's lock and queues `BID_ACCEPTED` for Alice.
6. Each watcher's **Writer thread** wakes up and sends the `BID_UPDATE` over the network to their screen.

---

## 3. Global Lock vs. Per-Item Lock (What Our Benchmark Proved)

We implemented two ways to lock the auction room:
- **`--lock-mode global`:** One giant lock for the whole server. Even if Alice bids on Item 1 and Bob bids on Item 2, they have to wait in line behind each other.
- **`--lock-mode item`:** Each item has its own lock. Bids on Item 1 and Item 2 can happen in parallel, while bids on the *same* item still wait in line.

**What we actually measured on this laptop (WSL2 Ubuntu 22.04):**
- **When bids are instant (`crit0ms`):** Both modes performed almost the same (`1.00x–1.05x`), peaking around ~1,760 ops/sec at 10 clients. Why? In Python, the **GIL** (Global Interpreter Lock) already lets only one thread run Python code at a time, and updating a few variables takes microseconds—so lock waiting isn't the bottleneck. (Threads are still great here because the server spends most of its time waiting on network I/O, which releases the GIL.)
- **When each accepted bid simulates a `1 ms` database save (`crit1ms`):** Per-item locking was **1.11x–1.48x faster** (peaking at 1,038 vs 702 ops/sec at 50 clients), because while one item waits on its `1 ms` save, other items can still accept bids in parallel!

---

## 4. How to Run & Test Everything Yourself (WSL `Ubuntu-22.04`)

### Option A: Run the Entire Pipeline (Tests + Race + Benchmark + Charts + Report)
```bash
cd /mnt/d/live-auction
bash run_all.sh --quick   # Fast ~1 minute smoke test of everything
# OR
bash run_all.sh           # Full ~12 minute run (all 80 benchmark runs)
```

### Option B: Run Each Step Individually
```bash
cd /mnt/d/live-auction
python3 -m unittest discover -s tests -v   # 1. Run all 37 automated tests
python3 tools/race_test.py --save           # 2. Run 100-client simultaneous race test
python3 tools/make_transcript.py            # 3. Generate sample session transcript
python3 tools/benchmark.py                  # 4. Run 80-run lock benchmark
python3 tools/plot_results.py               # 5. Generate PNG charts
python3 tools/make_report.py                # 6. Build results/REPORT.md
```

### Option C: Play With It Live (3 Terminals in WSL)
```bash
# Terminal 1 — Start the server
cd /mnt/d/live-auction
python3 -m auction.server --port 8888 --audit-log audit.jsonl

# Terminal 2 — Connect as Alice
cd /mnt/d/live-auction
python3 tools/interactive_client.py --port 8888 --user alice

# Terminal 3 — Connect as Bob
cd /mnt/d/live-auction
python3 tools/interactive_client.py --port 8888 --user bob
```
Try typing `items`, `watch 1`, `bid 1 100`, `raw {"type":"NOPE"}` (to trigger an error), and `quit`. When done, verify your session's audit log with:
```bash
python3 tools/serial_reference.py audit.jsonl
```

---

## 5. Other Useful Files to Check
- [docs/PROTOCOL.md](file:///d:/live-auction/docs/PROTOCOL.md) — Exact table of all 7 client requests and 11 server responses.
- [docs/DESIGN_NOTE.md](file:///d:/live-auction/docs/DESIGN_NOTE.md) — Short 1-page summary of design choices, rejected alternatives, and measured bottlenecks.
- [docs/VIVA_PREP.md](file:///d:/live-auction/docs/VIVA_PREP.md) — Common viva/interview questions and crisp answers.
- [results/REPORT.md](file:///d:/live-auction/results/REPORT.md) — Full benchmark tables and race test output from your machine.

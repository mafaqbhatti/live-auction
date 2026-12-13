#!/usr/bin/env python3
"""
race_test.py - proof that simultaneous bids are handled correctly
==================================================================

Starts a real server (in this process, real TCP sockets) and N clients (default 100).
For every round all clients wait on a barrier and then send their bid at the same
instant.  Two kinds of rounds alternate:

  same-amount : everybody bids exactly 500 on a fresh item.
                REQUIRED: exactly ONE client is told BID_ACCEPTED, N-1 get BID_REJECTED,
                and the server's final state for that item is (500, that client).
  distinct    : everybody bids a random amount (with duplicates).
                REQUIRED: the final high bid equals the largest amount sent, and the
                winner is one of the clients who sent that amount.

After all rounds the server's audit log is replayed by the independent serial
reference (tools/serial_reference.py) which must find no violation.  Both locking
strategies are tested by default.

    python tools/race_test.py                      # 100 clients, 20 rounds, both modes
    python tools/race_test.py --save               # also write results/race_test_output.txt
    python tools/race_test.py --clients 200 --rounds 40 --lock-mode item
"""

import argparse
import io
import os
import random
import sys
import threading

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))

import serial_reference                                     # noqa: E402
from auction import protocol as P                           # noqa: E402
from auction.client import AuctionClient                    # noqa: E402
from auction.core import ItemSpec                           # noqa: E402
from auction.server import AuctionServer, ServerConfig      # noqa: E402

SAME_AMOUNT = 500


def run_race(lock_mode, clients=100, rounds=20, crit_delay=0.0, seed=12345, out=None):
    """Run the race; return a dict with per-round results and an overall 'ok'."""
    out = out or io.StringIO()
    specs = [ItemSpec(r + 1, "race item %d" % (r + 1), 100, 1, 3600) for r in range(rounds)]
    server = AuctionServer(ServerConfig(port=0, lock_mode=lock_mode, crit_delay=crit_delay,
                                        keep_audit=True), specs)
    server.start()
    names = ["racer%03d" % i for i in range(clients)]
    barrier = threading.Barrier(clients, timeout=60)
    amounts = {}                      # (round, client index) -> amount
    for r in range(rounds):
        rng = random.Random(seed + r)
        for i in range(clients):
            amounts[(r, i)] = SAME_AMOUNT if r % 2 == 0 else rng.randint(1000, 1000 + clients // 2)
    results = {}                      # (round, client index) -> reply type
    errors = []
    lock = threading.Lock()

    def client_thread(i):
        c = None
        try:
            c = AuctionClient("127.0.0.1", server.port)
            c.login(names[i])
            for r in range(rounds):
                barrier.wait()                       # all clients released together
                reply = c.bid(r + 1, amounts[(r, i)], on_async=lambda m: None)
                with lock:
                    results[(r, i)] = reply["type"]
        except Exception as exc:                     # noqa: BLE001
            with lock:
                errors.append("client %d: %r" % (i, exc))
            barrier.abort()
        finally:
            if c:
                c.close()

    threads = [threading.Thread(target=client_thread, args=(i,)) for i in range(clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    rows, ok = [], not errors
    state = {s["item_id"]: s for s in server.house.final_state()}
    for r in range(rounds):
        acc = [i for i in range(clients) if results.get((r, i)) == P.BID_ACCEPTED]
        rej = [i for i in range(clients) if results.get((r, i)) == P.BID_REJECTED]
        st = state[r + 1]
        if r % 2 == 0:
            kind = "same-amount"
            good = (len(acc) == 1 and len(rej) == clients - 1 and st["current_bid"] == SAME_AMOUNT
                    and st["high_bidder"] == names[acc[0]] and st["bid_count"] == 1)
        else:
            kind = "distinct"
            best = max(amounts[(r, i)] for i in range(clients))
            best_senders = {names[i] for i in range(clients) if amounts[(r, i)] == best}
            good = (len(acc) >= 1 and len(acc) + len(rej) == clients and st["current_bid"] == best
                    and st["high_bidder"] in best_senders and st["bid_count"] == len(acc))
        ok &= good
        rows.append((r + 1, kind, len(acc), len(rej), st["high_bidder"], st["current_bid"], good))

    server.stop()
    report = serial_reference.verify_records(server.audit.records)
    ok &= report["ok"]

    print("RACE TEST  lock_mode=%s  clients=%d  rounds=%d  crit_delay=%.1f ms"
          % (lock_mode, clients, rounds, crit_delay * 1000), file=out)
    print("%-6s %-12s %-9s %-9s %-12s %-10s %s"
          % ("round", "kind", "accepted", "rejected", "winner", "final_bid", "result"), file=out)
    for row in rows:
        print("%-6d %-12s %-9d %-9d %-12s %-10d %s"
              % (row[0], row[1], row[2], row[3], row[4], row[5], "PASS" if row[6] else "FAIL"), file=out)
    for e in errors:
        print("ERROR:", e, file=out)
    print(serial_reference.format_report(report), file=out)
    print("OVERALL: %s  (%d/%d rounds passed)\n"
          % ("PASS" if ok else "FAIL", sum(1 for x in rows if x[6]), rounds), file=out)
    return {"ok": ok, "rows": rows, "report": report, "errors": errors, "text": out.getvalue()
            if isinstance(out, io.StringIO) else ""}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--clients", type=int, default=100)
    ap.add_argument("--rounds", type=int, default=20)
    ap.add_argument("--lock-mode", choices=("item", "global", "both"), default="both")
    ap.add_argument("--crit-delay-ms", type=float, default=0.0)
    ap.add_argument("--seed", type=int, default=12345)
    ap.add_argument("--save", action="store_true", help="write results/race_test_output.txt")
    args = ap.parse_args(argv)
    modes = ("item", "global") if args.lock_mode == "both" else (args.lock_mode,)
    buf, all_ok = io.StringIO(), True
    for mode in modes:
        res = run_race(mode, args.clients, args.rounds, args.crit_delay_ms / 1000.0, args.seed, out=buf)
        all_ok &= res["ok"]
    text = buf.getvalue()
    print(text)
    if args.save:
        os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
        with open(os.path.join(ROOT, "results", "race_test_output.txt"), "w") as fh:
            fh.write(text)
        print("saved results/race_test_output.txt")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())

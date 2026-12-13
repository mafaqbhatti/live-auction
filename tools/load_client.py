#!/usr/bin/env python3
"""
load_client.py - load generator that simulates many bidders
============================================================

Every simulated bidder is one thread with its own TCP connection.  To keep the
generator itself from becoming the bottleneck (CPython's GIL) the bidders are spread
over several worker PROCESSES (--procs).  All bidders log in, list the items and watch
a few of them, then wait on a barrier and start together.

Each bidder then performs --bids requests from a scripted, seeded mix:
    70 %  "raise"    : known high bid + random 1..25        (normally accepted)
    20 %  "lowball"  : amount 1                             (always refused: too_low)
    10 %  "tie"      : exactly the known high bid           (refused: equal bids lose)

Measured per request: latency = time from sending BID until its BID_ACCEPTED /
BID_REJECTED reply arrives (notifications that arrive in between are processed but
do not end the measurement).

    python tools/load_client.py --port 8888 --clients 50 --bids 100
"""

import argparse
import math
import multiprocessing as mp
import os
import random
import statistics
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from auction import protocol as P                  # noqa: E402
from auction.client import AuctionClient           # noqa: E402

MIX = (("raise", 0.70), ("lowball", 0.20), ("tie", 0.10))


def percentile(sorted_values, q):
    """Nearest-rank percentile (q in 0..100) of an already sorted list."""
    if not sorted_values:
        return float("nan")
    k = max(1, math.ceil(q / 100.0 * len(sorted_values)))
    return sorted_values[k - 1]


class Bidder(threading.Thread):
    def __init__(self, host, port, user, bids, seed, watch_n, think_s, ready, go):
        super().__init__(daemon=True)
        self.host, self.port, self.user = host, port, user
        self.bids, self.seed, self.watch_n, self.think_s = bids, seed, watch_n, think_s
        self.ready, self.go = ready, go
        self.latencies = []                 # seconds
        self.accepted = self.rejected = self.errors = self.notifications = 0
        self.setup_error = None
        self.known = {}

    def _on_async(self, msg):
        self.notifications += 1
        if msg.get("type") == P.BID_UPDATE:
            iid = msg["item_id"]
            self.known[iid] = max(self.known.get(iid, 0), msg["amount"])

    def run(self):
        client = None
        try:
            client = AuctionClient(self.host, self.port, connect_timeout=15)
            client.login(self.user, on_async=self._on_async)
            items = client.list_items(on_async=self._on_async)["items"]
            self.known = {i["item_id"]: max(i["current_bid"], i["start_price"] - 1)
                          for i in items if i["status"] == "open"}
            rng = random.Random(self.seed)
            ids = sorted(self.known)
            for iid in rng.sample(ids, min(self.watch_n, len(ids))):
                client.watch(iid, on_async=self._on_async)
        except Exception as exc:            # noqa: BLE001
            self.setup_error = repr(exc)
        try:
            self.ready.wait(120)            # every bidder in this process has finished set-up
            self.go.wait(120)               # ... and every process has (barrier in worker)
        except threading.BrokenBarrierError:
            pass
        if self.setup_error is not None or client is None:
            return
        kinds = [k for k, _ in MIX]
        weights = [w for _, w in MIX]
        try:
            for _ in range(self.bids):
                iid = rng.choice(ids)
                kind = rng.choices(kinds, weights)[0]
                known = self.known[iid]
                amount = known + rng.randint(1, 25) if kind == "raise" else 1 if kind == "lowball" \
                    else max(known, 1)
                t0 = time.perf_counter()
                reply = client.bid(iid, amount, timeout=60, on_async=self._on_async)
                self.latencies.append(time.perf_counter() - t0)
                if reply["type"] == P.BID_ACCEPTED:
                    self.accepted += 1
                    self.known[iid] = max(self.known[iid], amount)
                elif reply["type"] == P.BID_REJECTED:
                    self.rejected += 1
                    self.known[iid] = max(self.known[iid], reply.get("current_bid", 0))
                else:
                    self.errors += 1
                if self.think_s:
                    time.sleep(self.think_s)
        except Exception as exc:            # noqa: BLE001
            self.errors += 1
            self.setup_error = "during bidding: %r" % exc
        finally:
            client.close()


def _worker(host, port, users, bids, seed, watch_n, think_ms, mp_barrier, out_q):
    ready = threading.Barrier(len(users) + 1)
    go = threading.Event()
    bidders = [Bidder(host, port, u, bids, seed * 100003 + k, watch_n, think_ms / 1000.0, ready, go)
               for k, u in enumerate(users)]
    for b in bidders:
        b.start()
    try:
        ready.wait(180)
        mp_barrier.wait(180)                # all worker processes are ready
    except threading.BrokenBarrierError:
        pass
    t_start = time.time()
    go.set()
    for b in bidders:
        b.join()
    t_end = time.time()
    out_q.put({"t_start": t_start, "t_end": t_end,
               "latencies": [x for b in bidders for x in b.latencies],
               "accepted": sum(b.accepted for b in bidders),
               "rejected": sum(b.rejected for b in bidders),
               "errors": sum(b.errors for b in bidders),
               "notifications": sum(b.notifications for b in bidders),
               "failed_clients": sum(1 for b in bidders if b.setup_error),
               "first_error": next((b.setup_error for b in bidders if b.setup_error), None)})


def run_load(host, port, clients, bids, procs=2, seed=1, watch_n=2, think_ms=0.0, prefix="bidder"):
    """Run one load test; return a dict of metrics (see keys at the end)."""
    procs = max(1, min(procs, clients))
    ctx = mp.get_context("spawn")                      # portable (Linux/macOS/Windows)
    barrier = ctx.Barrier(procs)
    out_q = ctx.Queue()
    users = ["%s%04d" % (prefix, i) for i in range(clients)]
    chunks = [users[i::procs] for i in range(procs)]
    workers = [ctx.Process(target=_worker, args=(host, port, chunk, bids, seed + k, watch_n,
                                                 think_ms, barrier, out_q), daemon=True)
               for k, chunk in enumerate(chunks)]
    for w in workers:
        w.start()
    parts = []
    for _ in workers:
        try:
            parts.append(out_q.get(timeout=600))
        except Exception:                               # noqa: BLE001
            break
    for w in workers:
        w.join(timeout=10)
        if w.is_alive():
            w.terminate()
    if not parts:
        raise RuntimeError("load workers returned nothing")
    lat = sorted(x for p in parts for x in p["latencies"])
    duration = max(p["t_end"] for p in parts) - min(p["t_start"] for p in parts)
    total = len(lat)
    accepted = sum(p["accepted"] for p in parts)
    return {
        "clients": clients, "bids_per_client": bids, "total_ops": total,
        "accepted": accepted, "rejected": sum(p["rejected"] for p in parts),
        "errors": sum(p["errors"] for p in parts),
        "failed_clients": sum(p["failed_clients"] for p in parts),
        "first_error": next((p["first_error"] for p in parts if p["first_error"]), None),
        "notifications": sum(p["notifications"] for p in parts),
        "duration_s": duration,
        "ops_per_s": total / duration if duration > 0 else 0.0,
        "accepted_per_s": accepted / duration if duration > 0 else 0.0,
        "p50_ms": percentile(lat, 50) * 1000, "p95_ms": percentile(lat, 95) * 1000,
        "p99_ms": percentile(lat, 99) * 1000, "max_ms": (lat[-1] * 1000) if lat else float("nan"),
        "mean_ms": (statistics.fmean(lat) * 1000) if lat else float("nan"),
    }


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8888)
    ap.add_argument("--clients", type=int, default=50)
    ap.add_argument("--bids", type=int, default=100, help="requests per client")
    ap.add_argument("--procs", type=int, default=min(4, max(1, (os.cpu_count() or 2) // 2)),
                    help="worker processes that host the client threads")
    ap.add_argument("--watch", type=int, default=2, help="items each client watches")
    ap.add_argument("--think-ms", type=float, default=0.0)
    ap.add_argument("--seed", type=int, default=1)
    args = ap.parse_args(argv)
    prefix = "L%d_" % (int(time.time()) % 100000)       # unique names against a long-running server
    r = run_load(args.host, args.port, args.clients, args.bids, args.procs, args.seed,
                 args.watch, args.think_ms, prefix)
    print("clients=%(clients)d  ops=%(total_ops)d  accepted=%(accepted)d  rejected=%(rejected)d  "
          "errors=%(errors)d  failed_clients=%(failed_clients)d" % r)
    print("duration=%(duration_s).2fs  throughput=%(ops_per_s).0f ops/s  (%(accepted_per_s).0f accepted/s)" % r)
    print("latency ms: p50=%(p50_ms).2f  p95=%(p95_ms).2f  p99=%(p99_ms).2f  max=%(max_ms).2f" % r)
    if r["first_error"]:
        print("first error:", r["first_error"])
    return 0 if r["errors"] == 0 and r["failed_clients"] == 0 else 1


if __name__ == "__main__":
    mp.freeze_support()
    sys.exit(main())

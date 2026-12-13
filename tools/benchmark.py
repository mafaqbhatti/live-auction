#!/usr/bin/env python3
"""
benchmark.py - load-test the auction server and compare the two locking strategies
===================================================================================

For every combination of
    scenario    : simulated critical-section cost per accepted bid (--crit-delay-ms)
    clients     : number of simultaneous bidders (--clients)
    lock mode   : "global" (one lock for everything)  vs  "item" (one lock per item)
    repeat      : --repeats times (default 5; the MEDIAN is reported)
the script
  1. starts a FRESH server in its own process (so server and load generator do not
     share a Python interpreter / GIL),
  2. runs the load generator (tools/load_client.py),
  3. shuts the server down cleanly and REPLAYS its audit log through the serial
     reference (tools/serial_reference.py) - so every measured run is also a
     correctness check ("audit_ok" column),
  4. appends one row to results/benchmark_raw.csv.
Finally it writes results/benchmark_summary.csv / .md and results/benchmark_meta.json.

Lock modes are interleaved inside each repeat so both see the same background load.

NOTE on --crit-delay-ms: 0 means "no simulated cost" (the honest default).  A value > 0
makes every ACCEPTED bid sleep that long while holding its lock, to model a durable
write (database/disk).  It is a labelled simulation, not a measurement of real storage.

    python tools/benchmark.py                 # full run (several minutes)
    python tools/benchmark.py --quick         # smoke test: fewer clients / repeats
"""

import argparse
import csv
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOOLS = os.path.join(ROOT, "tools")
sys.path.insert(0, ROOT)
sys.path.insert(0, TOOLS)

import detect_hardware                      # noqa: E402
import load_client                          # noqa: E402
import serial_reference                     # noqa: E402

RAW_FIELDS = ["scenario", "crit_delay_ms", "lock_mode", "clients", "repeat", "total_ops", "accepted",
              "rejected", "errors", "failed_clients", "duration_s", "ops_per_s", "accepted_per_s",
              "p50_ms", "p95_ms", "p99_ms", "max_ms", "notifications", "audit_ok", "audit_decisions",
              "server_slow_dropped", "server_protocol_errors"]


def start_server(lock_mode, crit_ms, items, workdir, tag):
    port_file = os.path.join(workdir, "port_%s.txt" % tag)
    audit = os.path.join(workdir, "audit_%s.jsonl" % tag)
    log = open(os.path.join(workdir, "server_%s.log" % tag), "w")
    cmd = [sys.executable, "-m", "auction.server", "--port", "0", "--port-file", port_file,
           "--lock-mode", lock_mode, "--crit-delay-ms", str(crit_ms), "--demo-items", str(items),
           "--duration", "86400", "--audit-log", audit, "--stdin-control",
           "--idle-timeout", "120", "--login-timeout", "120", "--max-connections", "500"]
    proc = subprocess.Popen(cmd, cwd=ROOT, stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT,
                            text=True)
    deadline = time.time() + 20
    while time.time() < deadline:
        if os.path.exists(port_file):
            with open(port_file) as fh:
                text = fh.read().strip()
            if text:
                return proc, int(text), audit, log
        if proc.poll() is not None:
            raise RuntimeError("server exited early, see %s" % log.name)
        time.sleep(0.05)
    proc.kill()
    raise RuntimeError("server did not start within 20 s")


def stop_server(proc, log):
    try:
        proc.stdin.write("quit\n")
        proc.stdin.flush()
        proc.stdin.close()
    except (OSError, ValueError):
        pass
    try:
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
    log.close()


def run_once(lock_mode, crit_ms, clients, repeat, args, workdir):
    tag = "%s_%s_%d_%d" % (lock_mode, crit_ms, clients, repeat)
    proc, port, audit_path, log = start_server(lock_mode, crit_ms, args.items, workdir, tag)
    try:
        res = load_client.run_load("127.0.0.1", port, clients, args.bids, args.procs,
                                   seed=1000 + repeat, watch_n=args.watch, prefix="b")
    finally:
        stop_server(proc, log)
    with open(audit_path, encoding="utf-8") as fh:
        records = [json.loads(line) for line in fh if line.strip()]
    report = serial_reference.verify_records(records)
    summary = next((r for r in reversed(records) if r.get("event") == "summary"), {})
    stats = summary.get("stats", {})
    if not report["ok"]:
        keep = os.path.join(ROOT, "results", "FAILED_audit_%s.jsonl" % tag)
        os.replace(audit_path, keep)
        print("  !! audit replay FAILED, log kept at", keep, file=sys.stderr)
    row = {"scenario": "crit%gms" % crit_ms, "crit_delay_ms": crit_ms, "lock_mode": lock_mode,
           "clients": clients, "repeat": repeat, "audit_ok": int(report["ok"]),
           "audit_decisions": report["bids"], "server_slow_dropped": stats.get("slow_dropped", 0),
           "server_protocol_errors": stats.get("protocol_errors", 0)}
    for key in ("total_ops", "accepted", "rejected", "errors", "failed_clients", "duration_s", "ops_per_s",
                "accepted_per_s", "p50_ms", "p95_ms", "p99_ms", "max_ms", "notifications"):
        row[key] = res[key]
    return row, res.get("first_error")


def summarise(rows):
    groups = {}
    for r in rows:
        groups.setdefault((r["scenario"], r["clients"], r["lock_mode"]), []).append(r)
    out = []
    for (scenario, clients, mode), rs in sorted(groups.items()):
        med = lambda k: statistics.median(float(x[k]) for x in rs)        # noqa: E731
        out.append({"scenario": scenario, "crit_delay_ms": rs[0]["crit_delay_ms"], "clients": clients,
                    "lock_mode": mode, "runs": len(rs),
                    "ops_per_s": med("ops_per_s"), "ops_per_s_min": min(float(x["ops_per_s"]) for x in rs),
                    "ops_per_s_max": max(float(x["ops_per_s"]) for x in rs),
                    "accepted_per_s": med("accepted_per_s"), "p50_ms": med("p50_ms"),
                    "p95_ms": med("p95_ms"), "p99_ms": med("p99_ms"),
                    "errors": sum(int(x["errors"]) + int(x["failed_clients"]) for x in rs),
                    "audit_ok_runs": sum(int(x["audit_ok"]) for x in rs)})
    base = {(s["scenario"], s["clients"]): s for s in out if s["lock_mode"] == "global"}
    for s in out:
        g = base.get((s["scenario"], s["clients"]))
        s["throughput_vs_global"] = (s["ops_per_s"] / g["ops_per_s"]) if g and g["ops_per_s"] else ""
        s["p95_vs_global"] = (s["p95_ms"] / g["p95_ms"]) if g and g["p95_ms"] else ""
    return out


def write_markdown(summary, path):
    lines = ["| scenario | clients | lock mode | ops/s (median) | accepted/s | p50 ms | p95 ms | "
             "throughput vs global | audit replay | errors |",
             "|---|---:|---|---:|---:|---:|---:|---:|---|---:|"]
    for s in summary:
        rel = "%.2fx" % s["throughput_vs_global"] if s["throughput_vs_global"] != "" else "baseline"
        lines.append("| %s | %d | %s | %.0f | %.0f | %.2f | %.2f | %s | %d/%d PASS | %d |"
                     % (s["scenario"], s["clients"], s["lock_mode"], s["ops_per_s"], s["accepted_per_s"],
                        s["p50_ms"], s["p95_ms"], rel, s["audit_ok_runs"], s["runs"], s["errors"]))
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + "\n")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--clients", type=int, nargs="+", default=[10, 50, 100, 200])
    ap.add_argument("--repeats", type=int, default=5, help="runs per configuration (handout: at least 5)")
    ap.add_argument("--bids", type=int, default=50, help="requests per client per run")
    ap.add_argument("--items", type=int, default=10, help="number of auction items")
    ap.add_argument("--crit-delay-ms", type=float, nargs="+", default=[0.0, 1.0],
                    help="simulated durable-write cost scenarios (0 = none)")
    ap.add_argument("--lock-modes", nargs="+", default=["global", "item"], choices=["global", "item"])
    ap.add_argument("--procs", type=int, default=min(4, max(1, (os.cpu_count() or 2) // 2)),
                    help="load-generator worker processes")
    ap.add_argument("--watch", type=int, default=2)
    ap.add_argument("--out", default=os.path.join(ROOT, "results"))
    ap.add_argument("--quick", action="store_true", help="smoke test: clients 10 50, 2 repeats, 20 bids")
    args = ap.parse_args(argv)
    if args.quick:
        args.clients, args.repeats, args.bids = [10, 50], 2, 20
    os.makedirs(args.out, exist_ok=True)

    meta = {"started": time.strftime("%Y-%m-%d %H:%M:%S"), "args": vars(args),
            "hardware_autodetected": detect_hardware.collect(),
            "note": "Replace the placeholders in docs/HARDWARE_SPEC.md with the real specification."}
    with open(os.path.join(args.out, "benchmark_meta.json"), "w") as fh:
        json.dump(meta, fh, indent=2)

    raw_path = os.path.join(args.out, "benchmark_raw.csv")
    rows = []
    total = len(args.crit_delay_ms) * len(args.clients) * args.repeats * len(args.lock_modes)
    done = 0
    with open(raw_path, "w", newline="") as fh, tempfile.TemporaryDirectory(prefix="auction_bench_") as workdir:
        writer = csv.DictWriter(fh, fieldnames=RAW_FIELDS)
        writer.writeheader()
        for crit in args.crit_delay_ms:
            for clients in args.clients:
                for rep in range(1, args.repeats + 1):
                    for mode in args.lock_modes:          # interleaved: same conditions for both
                        done += 1
                        row, err = run_once(mode, crit, clients, rep, args, workdir)
                        rows.append(row)
                        writer.writerow(row)
                        fh.flush()
                        print("[%3d/%d] crit=%gms clients=%-4d run=%d %-6s %7.0f ops/s  p95=%6.2f ms  "
                              "errors=%d  audit=%s%s"
                              % (done, total, crit, clients, rep, mode, row["ops_per_s"], row["p95_ms"],
                                 row["errors"] + row["failed_clients"], "PASS" if row["audit_ok"] else "FAIL",
                                 ("  first_error=" + err) if err else ""), flush=True)
    summary = summarise(rows)
    with open(os.path.join(args.out, "benchmark_summary.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(summary[0].keys()))
        w.writeheader()
        w.writerows(summary)
    write_markdown(summary, os.path.join(args.out, "benchmark_summary.md"))
    print("\nwrote benchmark_raw.csv, benchmark_summary.csv, benchmark_summary.md in", args.out)
    print("next:  python tools/plot_results.py   then   python tools/make_report.py")
    bad = [r for r in rows if not r["audit_ok"] or r["errors"] or r["failed_clients"]]
    return 1 if bad else 0


if __name__ == "__main__":
    import multiprocessing
    multiprocessing.freeze_support()
    sys.exit(main())

#!/usr/bin/env python3
"""
plot_results.py - draw the benchmark charts (needs matplotlib:  pip install matplotlib)

Reads  results/benchmark_summary.csv  and writes one PNG per scenario plus a comparison chart:
    results/chart_<scenario>.png   throughput and p95 latency against number of clients
    results/chart_lock_comparison.png   item-lock throughput relative to the global lock
Error bars on throughput show the min..max of the repeated runs; the line is the median.
"""
import csv
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load(path):
    with open(path, newline="") as fh:
        rows = list(csv.DictReader(fh))
    for r in rows:
        for k in ("clients", "runs"):
            r[k] = int(r[k])
        for k in ("ops_per_s", "ops_per_s_min", "ops_per_s_max", "accepted_per_s", "p50_ms", "p95_ms", "p99_ms"):
            r[k] = float(r[k])
        r["ratio"] = float(r["throughput_vs_global"]) if r["throughput_vs_global"] not in ("", None) else None
    return rows


def main(argv=None):
    results = argv[0] if argv else os.path.join(ROOT, "results")
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib is not installed:  pip install matplotlib   (or: pip install -r requirements.txt)")
        return 1
    rows = load(os.path.join(results, "benchmark_summary.csv"))
    scenarios = sorted({r["scenario"] for r in rows}, key=lambda s: float(s[4:-2]))
    style = {"global": ("tab:red", "o", "global lock"), "item": ("tab:blue", "s", "per-item lock")}
    for sc in scenarios:
        fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4))
        for mode, (color, marker, label) in style.items():
            pts = sorted((r for r in rows if r["scenario"] == sc and r["lock_mode"] == mode),
                         key=lambda r: r["clients"])
            if not pts:
                continue
            xs = [p["clients"] for p in pts]
            a1.errorbar(xs, [p["ops_per_s"] for p in pts],
                        yerr=[[p["ops_per_s"] - p["ops_per_s_min"] for p in pts],
                              [p["ops_per_s_max"] - p["ops_per_s"] for p in pts]],
                        color=color, marker=marker, capsize=3, label=label)
            a2.plot(xs, [p["p95_ms"] for p in pts], color=color, marker=marker, label=label + " p95")
            a2.plot(xs, [p["p50_ms"] for p in pts], color=color, marker=marker, linestyle="--",
                    alpha=0.55, label=label + " p50")
        a1.set_title("Throughput (median of runs, bars = min..max)\nscenario: %s" % sc)
        a1.set_xlabel("simultaneous clients")
        a1.set_ylabel("requests per second")
        a2.set_title("Response time (median of runs)\nscenario: %s" % sc)
        a2.set_xlabel("simultaneous clients")
        a2.set_ylabel("milliseconds")
        for a in (a1, a2):
            a.grid(alpha=0.3)
            a.legend()
            a.set_ylim(bottom=0)
        fig.text(0.5, 0.005, "Hardware: see docs/HARDWARE_SPEC.md", ha="center", fontsize=8, color="gray")
        fig.tight_layout(rect=(0, 0.02, 1, 1))
        out = os.path.join(results, "chart_%s.png" % sc)
        fig.savefig(out, dpi=140)
        plt.close(fig)
        print("wrote", out)
    fig, ax = plt.subplots(figsize=(6.5, 4))
    for sc in scenarios:
        pts = sorted((r for r in rows if r["scenario"] == sc and r["lock_mode"] == "item" and r["ratio"]),
                     key=lambda r: r["clients"])
        if pts:
            ax.plot([p["clients"] for p in pts], [p["ratio"] for p in pts], marker="o", label=sc)
    ax.axhline(1.0, color="gray", linestyle=":")
    ax.set_xlabel("simultaneous clients")
    ax.set_ylabel("throughput: per-item lock / global lock")
    ax.set_title("Benefit of finer-grained locking")
    ax.grid(alpha=0.3)
    ax.legend()
    fig.tight_layout()
    out = os.path.join(results, "chart_lock_comparison.png")
    fig.savefig(out, dpi=140)
    print("wrote", out)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

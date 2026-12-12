#!/usr/bin/env python3
"""Fairness / throughput analysis for one waiting-room run (Experiment 1).

Reads every node's CSV in results/<run>/ and reports:
  - admitted throughput (requests/s) and per-node admissions
  - wait time (arrival -> admission) and total time (arrival -> result): p50/p95/p99
  - fairness: rank drift |admission rank - arrival rank| (mean, p95, max),
    and the share of out-of-order pairs (normalized Kendall tau distance)
  - final results (SUCCESS / FULL / FAILED) and inventory attempts

Ranks are computed over admitted requests only, so requests still queued when
the run stopped don't shift everyone else's position.

Standard library only.  Usage:
  python3 scripts/fairness.py results/exp1-local-n4-r200-t1
  python3 scripts/fairness.py results/exp1-* --summary results/summary.csv
"""
import argparse
import csv
import glob
import math
import os
import sys
from collections import Counter


def pct(sorted_vals, p):
    if not sorted_vals:
        return float("nan")
    k = (len(sorted_vals) - 1) * p
    lo, hi = math.floor(k), math.ceil(k)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


def count_inversions(a):
    """Number of pairs i<j with a[i] > a[j] (merge sort, O(n log n))."""
    a = list(a)
    tmp = [0] * len(a)
    inv = 0
    width = 1
    n = len(a)
    while width < n:
        for lo in range(0, n, 2 * width):
            mid, hi = min(lo + width, n), min(lo + 2 * width, n)
            i, j, k = lo, mid, lo
            while i < mid and j < hi:
                if a[i] <= a[j]:
                    tmp[k] = a[i]; i += 1
                else:
                    tmp[k] = a[j]; j += 1
                    inv += mid - i
                k += 1
            tmp[k:k + mid - i] = a[i:mid]; k += mid - i
            tmp[k:k + hi - j] = a[j:hi]
        a, tmp = tmp, a
        width *= 2
    return inv


def analyze(run_dir):
    rows = []
    for path in sorted(glob.glob(os.path.join(run_dir, "*.csv"))):
        with open(path, newline="") as f:
            rows.extend(csv.DictReader(f))
    complete = [r for r in rows if None not in r.values() and r.get("done_us")]
    if len(complete) < len(rows):
        print(f"{run_dir}: skipped {len(rows) - len(complete)} incomplete row(s)", file=sys.stderr)
    rows = [r for r in complete if r.get("admit_seq") and int(r["admit_seq"]) > 0]
    if not rows:
        return None

    for r in rows:
        for k in ("arrival_seq", "admit_seq", "arrival_us", "admit_us", "done_us", "attempts"):
            r[k] = int(r[k])

    # rank among admitted requests
    by_arrival = sorted(rows, key=lambda r: r["arrival_seq"])
    for i, r in enumerate(by_arrival):
        r["arrival_rank"] = i
    by_admit = sorted(rows, key=lambda r: r["admit_seq"])
    for i, r in enumerate(by_admit):
        r["admit_rank"] = i

    n = len(rows)
    drift = sorted(abs(r["admit_rank"] - r["arrival_rank"]) for r in rows)
    inversions = count_inversions([r["arrival_seq"] for r in by_admit])
    pairs = n * (n - 1) // 2

    waits = sorted((r["admit_us"] - r["arrival_us"]) / 1000 for r in rows)
    totals = sorted((r["done_us"] - r["arrival_us"]) / 1000 for r in rows)
    span_s = (by_admit[-1]["admit_us"] - by_admit[0]["admit_us"]) / 1e6
    results = Counter(r["result"] for r in rows)
    nodes = Counter(r["admit_node"] for r in rows)

    return {
        "run": os.path.basename(os.path.normpath(run_dir)),
        "admitted": n,
        "throughput_rps": n / span_s if span_s > 0 else float("nan"),
        "wait_p50_ms": pct(waits, .50), "wait_p95_ms": pct(waits, .95), "wait_p99_ms": pct(waits, .99),
        "total_p50_ms": pct(totals, .50), "total_p95_ms": pct(totals, .95), "total_p99_ms": pct(totals, .99),
        "drift_mean": sum(drift) / n, "drift_p95": pct(drift, .95), "drift_max": drift[-1],
        "out_of_order_pairs": inversions,
        "kendall_tau_distance": inversions / pairs if pairs else 0.0,
        "success": results.get("SUCCESS", 0), "full": results.get("FULL", 0), "failed": results.get("FAILED", 0),
        "mean_attempts": sum(r["attempts"] for r in rows) / n,
        "per_node": dict(sorted(nodes.items())),
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("run_dirs", nargs="+", help="results/<run> directories")
    ap.add_argument("--summary", help="append one row per run to this CSV")
    args = ap.parse_args()

    out = []
    for d in args.run_dirs:
        if not os.path.isdir(d):
            continue
        s = analyze(d)
        if s is None:
            print(f"{d}: no admitted requests", file=sys.stderr)
            continue
        out.append(s)
        print(f"== {s['run']}")
        print(f"  admitted {s['admitted']}  throughput {s['throughput_rps']:.1f}/s  per node {s['per_node']}")
        print(f"  wait  ms  p50 {s['wait_p50_ms']:.1f}  p95 {s['wait_p95_ms']:.1f}  p99 {s['wait_p99_ms']:.1f}")
        print(f"  total ms  p50 {s['total_p50_ms']:.1f}  p95 {s['total_p95_ms']:.1f}  p99 {s['total_p99_ms']:.1f}")
        print(f"  fairness  drift mean {s['drift_mean']:.2f}  p95 {s['drift_p95']:.0f}  max {s['drift_max']}"
              f"  out-of-order pairs {s['out_of_order_pairs']} (tau distance {s['kendall_tau_distance']:.5f})")
        print(f"  results   SUCCESS {s['success']}  FULL {s['full']}  FAILED {s['failed']}"
              f"  mean attempts {s['mean_attempts']:.2f}")

    if args.summary and out:
        fields = [k for k in out[0] if k != "per_node"]
        new = not os.path.exists(args.summary)
        with open(args.summary, "a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            if new:
                w.writeheader()
            w.writerows(out)
        print(f"appended {len(out)} row(s) to {args.summary}")


if __name__ == "__main__":
    main()

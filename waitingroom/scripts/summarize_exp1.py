#!/usr/bin/env python3
"""Average Experiment 1 trials per (mode, nodes, rate) into results/exp1-final-by-config.csv.

Uses results/summary-exp1-full.csv, swapping exp1-global-n1-r50-t2 (machine slept
mid-run) for its rerun in results/rerun-exp1.csv. Run from waitingroom/.
"""
import collections, csv, re, statistics as s

rows = [r for r in csv.DictReader(open("results/summary-exp1-full.csv"))
        if r["run"] != "exp1-global-n1-r50-t2"]
rows += list(csv.DictReader(open("results/rerun-exp1.csv")))

groups = collections.defaultdict(list)
for r in rows:
    groups[re.sub(r"-t\d+r?$", "", r["run"])].append(r)

def key(k):
    _, mode, n, rate = k.split("-")
    return mode, int(n[1:]), int(rate[1:])

cols = ["throughput_rps", "wait_p50_ms", "wait_p95_ms", "drift_mean", "drift_p95",
        "drift_max", "kendall_tau_distance", "success", "failed"]
with open("results/exp1-final-by-config.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["mode", "nodes", "offered_rps", "trials"] + [c + "_mean" for c in cols]
               + ["throughput_sd", "drift_mean_sd"])
    for k in sorted(groups, key=key):
        rs = groups[k]
        mean = lambda c: s.mean(float(x[c]) for x in rs)
        sd = lambda c: s.pstdev(float(x[c]) for x in rs)
        w.writerow(list(key(k)) + [len(rs)] + [round(mean(c), 4) for c in cols]
                   + [round(sd("throughput_rps"), 3), round(sd("drift_mean"), 3)])
print("wrote results/exp1-final-by-config.csv")

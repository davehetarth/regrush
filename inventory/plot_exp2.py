#!/usr/bin/env python3
"""Charts and summary table for Experiment 2.

Usage:  python3 plot_exp2.py [results_dir]      (default: results)

Reads every results/exp2_*.csv and writes, into the same folder:
  exp2_summary.csv                 mean and std across trials for every configuration
  exp2_<mode>_contention.png       throughput and p99 latency as demand concentrates
  exp2_<mode>_scaling.png          throughput and OCC conflicts as clients grow (one hot course)
"""
import glob
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

RESULTS = sys.argv[1] if len(sys.argv) > 1 else "results"
paths = sorted(p for p in glob.glob(os.path.join(RESULTS, "exp2_*.csv"))
               if not p.endswith("exp2_summary.csv"))
if not paths:
    sys.exit(f"No exp2_*.csv files in {RESULTS}/. Run the benchmark first.")
df = pd.concat([pd.read_csv(p) for p in paths], ignore_index=True)

# Fixed identity per strategy: color + marker, so lines are distinguishable without color.
STYLE = {
    "lock": dict(color="#257de0", marker="o", label="Pessimistic locking"),
    "occ": dict(color="#f47230", marker="s", label="Optimistic concurrency (CAS)"),
}
MODE_TITLE = {"inproc": "in-process", "http": "through router (HTTP)"}
TEXT, GRID = "#333333", "#e5e5e5"

plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": "#999999", "axes.labelcolor": TEXT,
    "xtick.color": TEXT, "ytick.color": TEXT, "axes.spines.top": False,
    "axes.spines.right": False, "axes.grid": True, "grid.color": GRID,
    "grid.linewidth": 0.8, "axes.axisbelow": True, "legend.frameon": False,
})

# ---- summary table ---------------------------------------------------------
keys = ["mode", "sweep", "strategy", "workers", "hot_courses", "capacity"]
metrics = ["throughput_rps", "p50_us", "p95_us", "p99_us", "conflicts_per_req",
           "client_retries", "errors", "overbooked_sections"]
summary = df.groupby(keys)[metrics].agg(["mean", "std"])
summary.columns = [f"{m}_{s}" for m, s in summary.columns]
summary = summary.reset_index()
summary["trials"] = df.groupby(keys).size().values
summary.to_csv(os.path.join(RESULTS, "exp2_summary.csv"), index=False, float_format="%.3f")


def plot_lines(ax, data, x, y, xlabel, ylabel, contention_axis=False, scale=1.0):
    for strategy, g in data.groupby("strategy"):
        agg = g.groupby(x)[y].agg(["mean", "std"]).reset_index().sort_values(x)
        s = STYLE.get(strategy, dict(color="#666666", marker="^", label=strategy))
        ax.errorbar(agg[x], agg["mean"] / scale, yerr=agg["std"].fillna(0) / scale,
                    color=s["color"], marker=s["marker"], markersize=6, linewidth=2,
                    capsize=3, label=s["label"])
    ax.set_xscale("log", base=2 if not contention_axis else 10)
    ticks = sorted(data[x].unique())
    ax.set_xticks(ticks)
    ax.set_xticklabels([str(t) for t in ticks])
    ax.minorticks_off()
    if contention_axis:
        ax.invert_xaxis()  # fewer courses (more contention) to the right
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.set_ylim(bottom=0)


def finish(fig, axes):
    # One shared legend under the plots, so it never covers data.
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=len(labels))
    fig.tight_layout(rect=(0, 0.08, 1, 1))


for mode in df["mode"].unique():
    m = df[df["mode"] == mode]
    title = MODE_TITLE.get(mode, mode)

    c = m[m["sweep"] == "contention"]
    if not c.empty:
        fig, axes = plt.subplots(1, 2, figsize=(9, 3.4))
        plot_lines(axes[0], c, "hot_courses", "throughput_rps",
                   "Courses receiving traffic (→ more contention)",
                   "Throughput (thousand req/s)", contention_axis=True, scale=1000)
        plot_lines(axes[1], c, "hot_courses", "p99_us",
                   "Courses receiving traffic (→ more contention)",
                   "p99 latency (µs)", contention_axis=True)
        workers = int(c["workers"].iloc[0])
        fig.suptitle(f"Contention sweep, {title}: {workers} concurrent clients", color=TEXT)
        finish(fig, axes)
        fig.savefig(os.path.join(RESULTS, f"exp2_{mode}_contention.png"), dpi=200)
        plt.close(fig)

    s = m[m["sweep"] == "scaling"]
    if not s.empty:
        fig, axes = plt.subplots(1, 2, figsize=(9, 3.4))
        plot_lines(axes[0], s, "workers", "throughput_rps", "Concurrent clients",
                   "Throughput (thousand req/s)", scale=1000)
        plot_lines(axes[1], s, "workers", "conflicts_per_req", "Concurrent clients",
                   "CAS conflicts per registration")
        fig.suptitle(f"Scaling on one hot course, {title}", color=TEXT)
        finish(fig, axes)
        fig.savefig(os.path.join(RESULTS, f"exp2_{mode}_scaling.png"), dpi=200)
        plt.close(fig)

# ---- correctness summary ---------------------------------------------------
print(f"Read {len(df)} trials from {len(paths)} file(s).")
bad = df[(df["overbooked_sections"] > 0) | (~df["audit_ok"].astype(bool))]
print("Correctness: " + ("ZERO overbooked sections in every trial ✔"
                         if bad.empty else f"{len(bad)} trial(s) FAILED the audit ✘"))
fill = df[df["sweep"] == "fill"]
for strategy, g in fill.groupby("strategy"):
    print(f"Fill test ({strategy}): {g['success'].mean():.0f} successes / "
          f"{g['capacity'].iloc[0]} seats, {g['full'].mean():.0f} FULL answers per trial")
cols = ["mode", "sweep", "strategy", "workers", "hot_courses",
        "throughput_rps_mean", "p99_us_mean", "conflicts_per_req_mean", "client_retries_mean"]
print()
print(summary[summary["sweep"] != "fill"][cols].to_string(index=False, float_format="%.2f"))
print(f"\nWrote exp2_summary.csv and charts to {RESULTS}/")

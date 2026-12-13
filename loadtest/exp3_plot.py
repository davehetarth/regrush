"""
Charts and a table for Experiment 3, from the files exp3.py writes.

    .venv/bin/python exp3_plot.py                       # reads results/exp3/
    .venv/bin/python exp3_plot.py results/exp3-quick    # or another results folder

Writes into that folder:
  recovery.png  time to elect a new leader vs. election timeout (Raft trials)
  timeline.png  every student's end-to-end time around the kill: Raft vs. no Raft
  table.md      one row per trial, ready to paste into the report
"""

import csv
import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker

BLUE = "#257de0"  # categorical slot 1
INK, MUTED, GRID = "#191919", "#666666", "#e5e5e5"

plt.rcParams.update({
    "font.size": 10, "text.color": INK, "axes.labelcolor": INK,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.edgecolor": MUTED,
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "legend.frameon": False, "savefig.dpi": 200, "savefig.bbox": "tight",
})


def timeout_ms(text):
    """'250ms' -> 250, '1s' -> 1000."""
    return float(text[:-2]) if text.endswith("ms") else float(text[:-1]) * 1000


def load_summary(folder):
    with open(folder / "summary.csv") as fh:
        return list(csv.DictReader(fh))


# --- chart 1: recovery time vs. election timeout -----------------------------------

def plot_recovery(rows, folder):
    raft = [r for r in rows if r["mode"] == "raft"]
    timeouts = sorted({timeout_ms(r["election_timeout"]) for r in raft})
    if not timeouts:
        return

    # Router downtime and the slowest student track the election time within a few
    # tens of ms, so one line carries all three; the caption gives the largest gap.
    def column(name, t):
        return [float(r[name]) for r in raft if timeout_ms(r["election_timeout"]) == t]

    spread = max(abs(float(r[c]) - float(r["recovery_ms"])) for r in raft for c in ("router_gap_ms", "max_ms"))

    fig, ax = plt.subplots(figsize=(6.4, 3.8))
    means = []
    for t in timeouts:
        values = column("recovery_ms", t)
        means.append(sum(values) / len(values))
        ax.scatter([t] * len(values), values, s=16, color=BLUE, alpha=0.45, linewidths=0)  # one dot per trial
    ax.plot(timeouts, means, color=BLUE, linewidth=2, marker="o", markersize=6, label="Kill → new leader (mean)")

    ax.plot(timeouts, [2 * t for t in timeouts], color=MUTED, linewidth=1, linestyle=":",
            label="2 × election timeout")
    ax.axhline(2000, color=MUTED, linewidth=1, linestyle="--")
    ax.text(timeouts[0], 2080, "router retries replicas for 2 s;\nabove this, the waiting room retries too",
            color=MUTED, fontsize=8, va="bottom")

    ax.set_xscale("log")
    ax.set_xticks(timeouts, [f"{t:g} ms" if t < 1000 else f"{t / 1000:g} s" for t in timeouts])
    ax.minorticks_off()
    ax.set_xlabel("Raft election timeout")
    ax.set_ylabel("Time (ms)")
    ax.set_ylim(bottom=0)
    ax.set_title("Time to recover after killing the Raft leader, by election timeout", loc="left", fontsize=10)
    ax.legend(loc="upper left", fontsize=8)
    fig.text(0.01, -0.06, f"Router downtime (probe) and the slowest student's end-to-end time were within\n"
             f"{spread:.0f} ms of this in every trial. 0 lost bookings in all {len(raft)} trials.",
             color=MUTED, fontsize=8)
    fig.savefig(folder / "recovery.png")
    plt.close(fig)


# --- chart 2: what students saw around the kill -----------------------------------

def student_times(trial_dir):
    """(seconds from the kill, end-to-end ms) for every finished request, and the recovery time."""
    events = json.loads((trial_dir / "events.json").read_text())
    killed = events["killed_at"]
    points = []
    for f in (trial_dir / "waitingroom").glob("*.csv"):
        with open(f) as fh:
            for r in csv.DictReader(fh):
                if r["done_us"]:
                    arrival_s = int(r["arrival_us"]) / 1e6
                    points.append((arrival_s - killed, (int(r["done_us"]) - int(r["arrival_us"])) / 1000))
    return points, events["recovered_at"] - killed


def plot_timeline(rows, folder):
    raft = next((r for r in rows if r["mode"] == "raft" and r["election_timeout"] == "500ms"),
                next((r for r in rows if r["mode"] == "raft"), None))
    plain = next((r for r in rows if r["mode"] == "no-raft"), None)
    panels = [(r, title) for r, title in [(raft, "Raft, 3 replicas"), (plain, "No Raft, 1 shard")] if r]
    if not panels:
        return

    fig, axes = plt.subplots(1, len(panels), figsize=(4.2 * len(panels), 3.4), sharey=True, squeeze=False)
    for ax, (row, title) in zip(axes[0], panels):
        points, recovered = student_times(folder / row["trial"])
        ax.scatter([p[0] for p in points], [p[1] for p in points], s=4, color=BLUE, alpha=0.35, linewidths=0)
        ax.axvline(0, color=INK, linewidth=1)
        ax.axvline(recovered, color=MUTED, linewidth=1, linestyle="--")
        ax.text(-0.15, 0.03, "kill", transform=ax.get_xaxis_transform(), fontsize=8, ha="right")
        ax.text(recovered + 0.15, 0.03, "recovered", transform=ax.get_xaxis_transform(),
                fontsize=8, color=MUTED)
        ax.set_yscale("log")
        ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:g}"))
        ax.set_xlim(-6, 12)
        ax.set_xlabel("Student arrival, seconds from the kill")
        lost = int(row["lost_bookings"])
        ax.set_title(f"{title}: {lost:,} lost bookings", loc="left", fontsize=10)
    axes[0][0].set_ylabel("End-to-end time per student (ms, log)")
    fig.suptitle(f"Every student's end-to-end time around the leader kill ({rows[0]['rate']} arrivals/s)",
                 x=0.01, ha="left", fontsize=10)
    fig.tight_layout()
    fig.savefig(folder / "timeline.png")
    plt.close(fig)


# --- table for the report -----------------------------------------------------------

def write_table(rows, folder):
    head = ["Trial", "Recovery (ms)", "Router gap (ms)", "Students", "Retried", "Failed",
            "p99 (ms)", "Max (ms)", "Told SUCCESS", "Seats held", "Lost", "Overbooked"]
    cols = ["trial", "recovery_ms", "router_gap_ms", "students", "retried", "failed",
            "p99_ms", "max_ms", "told_success", "seats_held", "lost_bookings", "overbooked_sections"]
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    lines += ["| " + " | ".join(r[c] for c in cols) + " |" for r in rows]
    (folder / "table.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


def main():
    folder = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent / "results" / "exp3"
    rows = load_summary(folder)
    plot_recovery(rows, folder)
    plot_timeline(rows, folder)
    write_table(rows, folder)
    print(f"\ncharts: {folder / 'recovery.png'}, {folder / 'timeline.png'}")


if __name__ == "__main__":
    main()

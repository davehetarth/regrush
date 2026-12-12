"""Run python plot_validation.py .validation/results/<batch>.csv with matplotlib."""
import csv
import json
from pathlib import Path
import re
import sys

import matplotlib.pyplot as plt

source = Path(sys.argv[1])
out = source.parent / (source.stem + "-figures")
out.mkdir(exist_ok=True)
with source.open() as f:
    rows = list(csv.DictReader(f))
assert len(rows) == 6
for row in rows:
    root = source.parent / row["run"]
    _, mode, n = row["run"].rsplit("-", 2)
    row.update(mode=mode, replicas=n)
    data = (root / "load.txt").read_text()
    for key, value in re.findall(r"(p50|p95|p99|max)=([\d.]+)", data):
        row["client_" + key + "_ms"] = value
    row["offered_rps"] = re.search(r"\(([\d.]+)/s\)", data)[1]
    audit = json.loads((root / "audit.json").read_text())
    row["overbooked_sections"] = audit["overbooked_sections"]
    row["confirmed"] = sum(c["confirmed"] for c in audit["courses"])
    assert row["confirmed"] == int(row["success"]) and audit["ok"]
with (out / "metrics.csv").open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)

for name, title, metrics in [
    ("latency", "Registration latency at 200 offered requests/s",
     [("wait_p95_ms", "Queue wait · p95 (ms)"), ("client_p95_ms", "Client round trip · p95 (ms)")]),
    ("throughput", "Admission throughput and fairness",
     [("throughput_rps", "Admissions per second"), ("drift_mean", "Mean absolute rank drift (positions)")])]:
    fig, axes = plt.subplots(1, 2, figsize=(10, 4.4))
    fig.subplots_adjust(left=.075, right=.98, top=.74, bottom=.24, wspace=.26)
    fig.text(.035, .9, title, weight="bold", fontsize=16, color="#122b45")
    for ax, (metric, label) in zip(axes, metrics):
        for mode, offset, color in [("global", -.19, "#126798"), ("local", .19, "#bb501e")]:
            values = [float(r[metric]) for r in rows if r["mode"] == mode]
            bars = ax.bar([x+offset for x in range(3)], values, .36, color=color, label=mode.title())
            ax.bar_label(bars, fmt="%.3g" if metric != "drift_mean" else "%.4g", padding=3, fontsize=9)
        ax.set_xticks([0,1,2], ["1", "2", "4"])
        ax.set_xlabel("Waiting-room replicas")
        ax.set_title(label, loc="left", fontsize=11)
        ax.set_ylim(0, max(.0001, ax.get_ylim()[1]*1.17))
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#dfe7ed")
        ax.spines[["top","right","left"]].set_visible(False)
    axes[1].legend(loc="upper right", bbox_to_anchor=(1.03,1.48), ncol=2, frameon=False)
    fig.text(.035,.045,"RegRush  /  Docker Desktop · One 30 s run per configuration · Shared host · Two lock shards · No admission cap",fontsize=9)
    fig.savefig(out / (name + ".png"), dpi=200)
    plt.close(fig)

"""Create report figures from the exported evidence. Requires matplotlib."""
import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median
import sys

from measure import ROOT, save_csv

sys.path.append(str(ROOT / ".validation/plotlib"))
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

dest = ROOT.parents[1] / ("RegRush saturation " + sys.argv[1])
with (dest / "stages.csv").open() as f:
    stages = list(csv.DictReader(f))
groups = defaultdict(list)
for row in stages:
    groups[int(row["rooms"]), int(row["users"])].append(row)
rooms = [1, 2, 4]
levels = sorted({key[1] for key in groups})
if any(len(groups[n, u]) != 3 for n in rooms for u in levels):
    raise ValueError("Need three complete sweeps for each room count")
summary = []
for n in rooms:
    for level in levels:
        vals = groups[n, level]
        item = dict(rooms=n, users=level)
        for key in ("offered_rps", "accepted_rps", "completed_rps", "join_p95_ms",
                    "queue_p95_ms", "inventory_p95_ms", "total_p95_ms"):
            data = [float(v[key]) for v in vals]
            item[key] = median(data)
            if key == "completed_rps":
                item.update(low=min(data), high=max(data))
        base = median(float(v["completed_rps"]) for v in groups[1, level])
        item["speedup"] = item["completed_rps"] / base
        item["efficiency_pct"] = item["speedup"] * 100 / n
        summary.append(item)
save_csv(dest / "summary.csv", summary)

# Use the sample timestamp published by the collector, discarding stale scrapes.
metrics = json.loads((dest / "prometheus.json").read_text())
times = {t:float(v) for m in metrics if m["metric"]["__name__"] ==
         "regrush_container_sample_seconds" for t,v in m["values"]}
samples = defaultdict(dict)
for m in metrics:
    k = m["metric"]["__name__"]
    if k not in ("regrush_container_cpu_cores", "regrush_container_memory_bytes"):
        continue
    container = m["metric"]["container"].removeprefix("regrush-validation-")
    for t, v in m["values"]:
        if t in times and 0 <= t-times[t] < 10:
            samples[times[t],container][k.removeprefix("regrush_container_")] = float(v)
resources = []
for row in stages:
    for (t,c), data in sorted(samples.items()):
        if float(row["start"])-2 <= t < float(row["stop"])+1:
            resources.append(dict(run=row["run"], rooms=row["rooms"], users=row["users"],
                                  time=t, container=c, **data))
save_csv(dest / "resources.csv", resources)

colors = ["#126493", "#cc521d", "#008067"]
plt.rcParams.update({"font.size":11, "axes.spines.top":False, "axes.spines.right":False,
                     "axes.edgecolor":"#b9c5ce", "text.color":"#182f42", "axes.titleweight":"bold"})
fig, axes = plt.subplots(1, 2, figsize=(12,5.6))
for n, color, marker in zip(rooms, colors, ["o","s","^"]):
    data = [r for r in summary if r["rooms"] == n]
    throughput = [r["completed_rps"] for r in data]
    axes[0].errorbar(range(len(levels)), throughput, color=color, marker=marker, lw=2,
                     yerr=[[r["completed_rps"]-r["low"] for r in data],
                           [r["high"]-r["completed_rps"] for r in data]],
                     capsize=4, label=f"{n} room" + ("s" if n > 1 else ""))
    axes[1].plot([r["offered_rps"] for r in data], [r["total_p95_ms"] for r in data],
                 color=color, marker=marker, lw=2)
axes[0].set_xticks(range(len(levels)), [f"{x:,}" for x in levels])
axes[0].set(xlabel="Concurrent Locust users", ylabel="Completed registrations / second", ylim=(0,None))
axes[0].set_title("Completed registrations", loc="left", pad=14)
axes[1].set(xlabel="Measured first attempts / second", ylabel="Arrival to completion (ms, log scale)", yscale="log")
axes[1].set_title("95th percentile registration time", loc="left", pad=14)
for ax in axes:
    ax.grid(axis="y", alpha=.25)
    ax.set_axisbelow(True)
fig.legend(loc="upper right", bbox_to_anchor=(.98,.99), ncol=3, frameon=False)
fig.suptitle("RegRush  /  Global queue", x=.055, y=.96, ha="left", fontsize=18, weight="bold")
fig.subplots_adjust(left=.085,right=.97,bottom=.23,top=.76,wspace=.29)
fig.text(.055,.05,"Medians of three sweeps per configuration. Bars span the observed range. Each point covers six seconds on one Docker host.")
fig.savefig(dest/"scaling.png", dpi=180)

names = ["locust", "lb", "waiting-room", "redis", "inventory-router", "inventory-shard"]
fig, axes = plt.subplots(1,2,figsize=(12,5.6))
for ax,key,title in zip(axes,["cpu_cores","memory_bytes"],["CPU usage (cores)", "Working memory (MiB)"]):
    for i,n in enumerate(rooms):
        heights = []
        for name in names:
            series = defaultdict(float)
            for row in resources:
                if int(row["rooms"]) != n or int(row["users"]) != levels[-1]:
                    continue
                c = row["container"]
                if c.startswith(name) and "exporter" not in c:
                    series[row["time"]] += row[key]
            heights.append(median(series.values()) / (1 if key=="cpu_cores" else 2**20))
        ax.barh([x+.23*(1-i) for x in range(6)], heights, height=.21, color=colors[i],
                label=f"{n} room" + ("s" if n>1 else ""))
    ax.set_yticks(range(6), ["Locust", "nginx", "Rooms", "Redis", "Router", "Shards"])
    ax.set_title(title, loc="left", pad=13)
    ax.grid(axis="x", alpha=.25)
    ax.set_axisbelow(True)
fig.legend(*axes[0].get_legend_handles_labels(), loc="upper right",
           bbox_to_anchor=(.98,.99), ncol=3, frameon=False)
fig.suptitle(f"Resources at {levels[-1]:,} users", x=.05, y=.96, ha="left", fontsize=18, weight="bold")
fig.subplots_adjust(left=.1,right=.97,bottom=.18,top=.77,wspace=.32)
fig.text(.05,.055,"Median sampled usage across three sweeps. Rooms and shards are summed per sample. All services share one host.")
fig.savefig(dest/"resources.png", dpi=180)

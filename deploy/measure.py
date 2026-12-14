"""Summarize a saturation batch using actual event times and Prometheus samples."""
from collections import Counter
import csv
import json
import math
from pathlib import Path
import shutil
import sys
from urllib.parse import urlencode
from validate import ROOT, OUT, api


def read_csv(folder):
    for file in folder.glob("*.csv"):
        with file.open(newline="") as f:
            yield from csv.DictReader(f)


def save_csv(path, rows):
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def p95(values):
    return round(sorted(values)[math.ceil(.95 * len(values)) - 1], 3) if values else None


def report(folder):
    info = json.loads((folder / "trial.json").read_text())
    audit = json.loads((folder / "audit.json").read_text())
    client = list(read_csv(folder / "client"))
    rows = list(read_csv(folder))
    bookings = Counter(r["course_id"] for r in rows if r["result"] == "SUCCESS")
    assert len({r["request_id"] for r in rows}) == len(rows) == info["rows"]
    assert audit["strategy"] == "occ" and audit["ok"] and len(audit["courses"]) == 100
    assert all(c["capacity"] == 1000000 and c["confirmed"] == bookings[c["course_id"]]
               and c["consistent"] for c in audit["courses"])
    assert sum(bookings.values()) == len(rows)
    assert len({r["accept_node"] for r in rows}) == info["rooms"]
    for rank, r in enumerate(sorted(rows, key=lambda r: int(r["arrival_seq"]))):
        r["arrival_rank"] = rank
    for rank, r in enumerate(sorted(rows, key=lambda r: int(r["admit_seq"]))):
        for key in ("arrival_us", "admit_us", "done_us"):
            r[key] = int(r[key]) / 1e6
        r["drift"] = abs(r["arrival_rank"] - rank)
    starts = list(map(float, next((folder / "client").glob("*clock.txt")).read_text().split()))
    levels = list(map(int, info["levels"].split(",")))
    assert len(starts) == len(levels)
    for r in client:
        r["end"] = float(r["timestamp"])
        r["start"] = r["end"] - float(r["ms"]) / 1000
    last_response = max(r["end"] for r in client)
    trial = dict(run=folder.name, rooms=info["rooms"], repeat=info["repeat"],
                 workers=info["workers"],
                 arrivals_after_last_response=sum(r["arrival_us"] > last_response for r in rows),
                 joined=info["joined"], confirmed=info["confirmed"],
                 gap=len(rows)-info["joined"], failed_http=sum(int(r["failed"]) for r in client),
                 client_retries=sum("retry" in r["request"] for r in client),
                 inventory_retries=sum(int(r["attempts"])-1 for r in rows),
                 drift_max=max(r["drift"] for r in rows), audit_ok=audit["ok"],
                 final_queue=info["stats"]["queue_depth"])
    measurements = []
    for i, level in enumerate(levels):
        start = starts[i] + 3
        stop = starts[i] + info["seconds"] - 1
        assert last_response >= stop and (i+1 == len(starts) or starts[i+1] >= stop)
        span = stop - start
        arrivals = [r for r in rows if start <= r["arrival_us"] < stop]
        requests = [r for r in client if start <= r["start"] < stop]
        completed = sum(start <= r["done_us"] < stop for r in rows)
        def queued(t):
            return sum(r["arrival_us"] < t <= r["admit_us"] for r in rows)
        measurements.append(dict(run=folder.name, rooms=info["rooms"], repeat=info["repeat"],
            users=level, start=start, stop=stop,
            offered_rps=sum(r["request"] == "/join" for r in requests)/span,
            accepted_rps=len(arrivals)/span, completed_rps=completed/span,
            http_failures=sum(int(r["failed"]) for r in requests),
            join_p95_ms=p95([float(r["ms"]) for r in requests]),
            total_p95_ms=p95([(r["done_us"]-r["arrival_us"])*1000 for r in arrivals]),
            queue_p95_ms=p95([(r["admit_us"]-r["arrival_us"])*1000 for r in arrivals]),
            inventory_p95_ms=p95([float(r["inventory_ms"]) for r in arrivals]),
            queue_start=queued(start), queue_end=queued(stop),
            drift_max=max((r["drift"] for r in arrivals), default=None)))
    return trial, measurements


if __name__ == "__main__":
    batch = sys.argv[1]
    dest = ROOT.parents[1] / ("RegRush saturation " + batch)
    dest.mkdir(exist_ok=True)
    trials, stages = [], []
    for file in sorted(OUT.glob(batch + "-sweep-*/trial.json")):
        folder = file.parent
        trial, data = report(folder)
        print(trial)
        trials.append(trial)
        stages.extend(data)
        shutil.copytree(folder, dest / "raw" / folder.name, dirs_exist_ok=True)
    save_csv(dest / "trials.csv", trials)
    save_csv(dest / "stages.csv", stages)
    query = urlencode(dict(start=int(min(r["start"] for r in stages))-10,
                           end=int(max(r["stop"] for r in stages))+10, step=5,
                           query='{__name__=~"regrush_container_.*|wr_queue_depth|wr_inflight|wr_completed_total|regrush_inventory_register_total|wr_joins_total|wr_admitted_total"}'))
    metrics = api("/api/v1/query_range?" + query, port=19090)["data"]["result"]
    (dest / "prometheus.json").write_text(json.dumps(metrics))

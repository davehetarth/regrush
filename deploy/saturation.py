"""Run on an idle regrush-validation stack. Resets validation state each trial."""
import argparse
import csv
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from validate import BATCH, api, compose, prepare


def trial(n, repeat, workers, levels, seconds):
    label = f"sweep-{n}-{repeat}"
    folder = prepare("global", n, label)
    name = folder.name
    print("Starting", name, flush=True)
    args = ["run", "--rm", "--no-deps", "-e", f"LEVELS={levels}",
            "-e", f"SECONDS_PER_LEVEL={seconds}", "-e", f"LABEL={name}",
            "locust", "-f", "sweep.py", "--headless", "-H", "http://lb",
            "--only-summary", "--stop-timeout", "5", "--exit-code-on-error", "0"]
    if workers > 1:
        args.extend(["--processes", str(workers)])
    start = time.time()
    log = compose(*args)
    (folder / "load.txt").write_text(log)
    end = time.time()
    client = folder / "client"
    client.mkdir()
    shutil.copy2(Path(".validation/locust") / (name + "-clock.txt"), client)
    for file in Path(".validation/locust").glob(name + "-*.csv"):
        shutil.copy2(file, client)
    joined = sum(int(r["failed"]) == 0 for f in client.glob("*.csv")
                 for r in csv.DictReader(f.open()))
    for _ in range(90):
        stats = api("/admin/stats")
        audit = api("/audit", port=18081)
        confirmed = sum(c["confirmed"] for c in audit["courses"])
        if not stats["queue_depth"] and confirmed >= joined:
            break
        time.sleep(1)
    time.sleep(1)
    rows = sum(sum(1 for line in f.open()) - 1 for f in folder.glob("*.csv"))
    info = dict(start=start, end=end, rooms=n, repeat=repeat, workers=workers,
                levels=levels, seconds=seconds, joined=joined, confirmed=confirmed,
                rows=rows, stats=stats)
    print(info, flush=True)
    for key, obj in [("audit", audit), ("trial", info)]:
        (folder / (key + ".json")).write_text(json.dumps(obj, indent=2))
    if not (audit["ok"] and rows == confirmed >= joined > 0 and not stats["queue_depth"]
            and len(list(client.glob("*.csv"))) == workers):
        raise RuntimeError("Inspect audit and Locust counts for " + name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--pilot", action="store_true")
    parser.add_argument("--pilot-rooms", type=int, nargs="+", choices=(1, 2, 4), default=[1])
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--levels", default="200,500,1000,2000,4000")
    parser.add_argument("--seconds", type=int, default=10)
    args = parser.parse_args()
    if args.seconds < 5 or args.seconds * len(args.levels.split(",")) > 150:
        parser.error("Allow at least 5s per stage and up to 150s total before cooldown")
    if args.workers < 1 or min(map(int, args.levels.split(","))) < 1:
        parser.error("Workers and levels must be positive")
    os.environ.update(INV_CAPACITY="1000000", INV_STRATEGY="occ", WR_ADMIT_RATE="0",
                      WR_MAX_INFLIGHT="64")
    Path(".validation/locust").mkdir(parents=True, exist_ok=True)
    collector = subprocess.Popen([sys.executable, "container_stats.py"])
    try:
        for i, order in enumerate([args.pilot_rooms] if args.pilot else [[1,2,4], [2,4,1], [4,1,2]]):
            for rooms in order:
                trial(rooms, i+1, args.workers, args.levels, args.seconds)
    finally:
        collector.terminate()
        collector.wait()

"""Isolated Docker Desktop integration checks. Run from deploy/ with Python 3."""
import csv
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parent
os.chdir(ROOT)
for line in Path("validation.env").read_text().splitlines():
    key, value = line.split("=", 1)
    os.environ[key] = value
DC = ["docker", "compose", "-p", "regrush-validation", "-f", "compose.yaml", "-f", "validation.yaml"]
BATCH = time.strftime("%Y%m%d-%H%M%S")
OUT = Path(".validation/results")


def compose(*args):
    try:
        return subprocess.check_output(DC + list(args), text=True, timeout=180, stderr=subprocess.STDOUT)
    except subprocess.CalledProcessError as exc:
        print(exc.output, file=sys.stderr)
        raise


def api(path, data=None, port=18080):
    body = json.dumps(data).encode() if data is not None else None
    with urlopen(f"http://127.0.0.1:{port}{path}", body, timeout=15) as response:
        return json.load(response)


def prepare(mode, n, label):
    os.environ["WR_MODE"] = mode
    compose("up", "-d", "--wait", "--scale", f"waiting-room={n}")
    time.sleep(6)
    run = f"{BATCH}-{label}"
    api("/admin/reset?run=" + run, {})
    api("/reset", {}, 18081)
    for _ in range(30):
        targets = api("/api/v1/targets", port=19090)["data"]["activeTargets"]
        rooms = [t for t in targets if t["labels"]["job"] == "waiting-room"]
        if (len(rooms) == n and all(t["health"] == "up" for t in targets)
                and len(list((OUT / run).glob("*.csv"))) == n):
            return OUT / run
        time.sleep(1)
    raise RuntimeError(f"Check targets and log files for {run}")


def audit(count, folder):
    result = api("/audit", port=18081)
    (folder / "audit.json").write_text(json.dumps(result))
    assert result["ok"] and len(result["courses"]) == 100
    assert sum(c["confirmed"] for c in result["courses"]) == count, count


def trial(mode, n):
    folder = prepare(mode, n, f"{mode}-{n}")
    (folder / "started.txt").write_text(str(time.time()))
    log = compose("run", "--rm", "--no-deps", "loadgen", "-target", "http://lb",
                  "-duration", "30s", "-rps", "200")
    (folder / "ended.txt").write_text(str(time.time()))
    (folder / "load.txt").write_text(log)
    print(folder, log, flush=True)
    count = int(re.search(r"sent (\d+)", log)[1])
    assert f"map[SUCCESS:{count}]" in log
    audit(count, folder)
    summary = OUT / (BATCH + ".csv")
    subprocess.run([sys.executable, "../waitingroom/scripts/fairness.py", str(folder),
                    "--summary", str(summary)], check=True)
    with summary.open() as file:
        row = list(csv.DictReader(file))[-1]
    assert int(row["success"]) == count
    assert mode != "global" or float(row["drift_max"]) == 0


def reliability():
    os.environ.update(WR_MAX_QUEUE="2", WR_ADMIT_RATE="2")
    folder = prepare("global", 1, "reliability")
    def join(i, wait=False):
        return api("/join?wait=1" if wait else "/join",
                   dict(student_id="test", course_id="C001", request_id=f"check-{i}"))
    assert join(0, True)["state"] == "SUCCESS"
    assert join(0, True)["duplicate"]
    audit(1, folder)
    accepted = 1
    for i in range(1, 10):
        try:
            join(i)
            accepted += 1
        except HTTPError as exc:
            assert exc.code == 503 and json.load(exc)["state"] == "REJECTED"
            break
    else:
        raise RuntimeError("Queue never rejected excess traffic")
    time.sleep(3)
    audit(accepted, folder)
    compose("stop", "inventory-router")
    try:
        join(20)
        time.sleep(1.5)
    finally:
        compose("start", "inventory-router")
    for _ in range(20):
        result = api("/status/check-20")
        if result["state"] == "SUCCESS":
            break
        time.sleep(.5)
    assert result["state"] == "SUCCESS" and result["attempts"] > 1, result
    audit(accepted + 1, folder)
    print("Duplicate, rejection, router outage and retry checks passed", result)


if __name__ == "__main__":
    collector = subprocess.Popen([sys.executable, "container_stats.py"])
    try:
        compose("build", "loadgen", "waiting-room", "inventory-router", "inventory-shard0", "inventory-shard1")
        for mode in ("global", "local"):
            for n in (1, 2, 4):
                trial(mode, n)
        reliability()
    finally:
        collector.terminate()
        collector.wait()

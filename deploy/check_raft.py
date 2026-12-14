"""Run only against the dedicated regrush-raft-check Compose project."""
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
import csv
import json
from pathlib import Path
import time

from validate import api, BATCH, compose, DC, OUT

DC[3] = "regrush-raft-check"
DC.extend(["-f", "raft.yaml", "-f", "raft-check.yaml"])
run = "raft-" + BATCH
out = Path(".validation") / run
bookings = []


def save(name, value):
    (out / (name + ".json")).write_text(json.dumps(value, indent=2))


def cluster(shard, absent=None, previous=None):
    for _ in range(120):
        try:
            nodes = [api("/raft/status", port=18100 + 3 * shard + i)
                     for i in range(3) if i != absent]
        except OSError:
            time.sleep(.2)
            continue
        leaders = [n for n in nodes if n["state"] == "Leader"]
        if len(leaders) == 1:
            leader = leaders[0]
            if (leader["node_id"] != previous
                    and all(n["leader_id"] == leader["node_id"] and n["term"] == leader["term"]
                            and n["raft"]["applied_index"] == leader["raft"]["commit_index"]
                            for n in nodes)):
                return leader["node_id"], nodes
        time.sleep(.2)
    raise RuntimeError(f"Shard {shard} did not converge")


def register(i):
    body = dict(request_id=f"{run}-{i}", student_id=f"S{i}", course_id=f"C{i%2:03}")
    start = time.time()
    reply = api("/join?wait=1", body)
    if reply.get("state") != "SUCCESS":
        raise RuntimeError(reply)
    return dict(body=body, start=start, end=time.time(), reply=reply)


def audit(label):
    result = api("/audit", port=18081)
    save(label, result)
    counts = Counter(b["body"]["course_id"] for b in bookings)
    if not (result["ok"] and len(result["courses"]) == 100 and
            all(c["consistent"] and c["confirmed"] == counts[c["course_id"]]
                for c in result["courses"])):
        raise RuntimeError(f"Unexpected inventory at {label}")
    save("bookings", bookings)


def metrics(label, expected):
    for _ in range(30):
        series = api("/api/v1/query?query=regrush_raft_is_leader", port=19090)["data"]["result"]
        replicas = [r for r in series if r["metric"]["job"] == "inventory-shards"]
        if len(replicas) == expected and sum(float(r["value"][1]) for r in replicas) == 2:
            save(label, replicas)
            return
        time.sleep(1)
    raise RuntimeError("Unexpected Prometheus replica or leader count")


def failover(shard, pool):
    label = f"shard{shard}"
    old, nodes = cluster(shard)
    save(label + "-before", nodes)
    index = int(old[1:])
    service = f"inventory-shard{shard}" + ("", "-b", "-c")[index]
    prior = list(bookings)
    start = time.time()
    try:
        crash = pool.submit(compose, "kill", "-s", "SIGKILL", service)
        # Keep traffic flowing during the Docker command and election.
        jobs = []
        for i in range(120):
            jobs.append(pool.submit(register, len(prior) + i))
            time.sleep(.025)
        crash.result()
        bookings.extend(f.result() for f in jobs)
        new, survivors = cluster(shard, index, old)
        save(label + "-survivors", survivors)
        audit(label + "-after-election")
        # Bypass the waiting-room cache to test replicated request deduplication.
        for b in prior:
            if b["body"]["course_id"] == f"C{shard:03}":
                reply = api("/register", b["body"], 18081)
                if reply["status"] != "SUCCESS":
                    raise RuntimeError(reply)
        audit(label + "-after-replay")
        metrics(label + "-down", 5)
        bookings.extend(pool.map(register, range(len(bookings), len(bookings)+10)))
        audit(label + "-degraded")
    finally:
        compose("start", service)
    leader, nodes = cluster(shard)
    save(label + "-restored", nodes)
    metrics(label + "-up", 6)
    audit(label + "-restored-audit")
    event = dict(shard=shard, killed=service, start=start, end=time.time(),
                 before=old, replacement=new, restored=leader, bookings=len(bookings))
    print(event, flush=True)
    return event


if __name__ == "__main__":
    out.mkdir(parents=True)
    print(out, flush=True)
    if compose("ps", "-q").strip():
        raise RuntimeError("Stop the existing regrush-raft-check project before testing")
    compose("up", "-d", "--build", "--wait", "--scale", "waiting-room=2")
    for shard in (0, 1):
        cluster(shard)
    metrics("initial", 6)
    api("/admin/reset?run=" + run, {})
    api("/reset", {}, 18081)
    with ThreadPoolExecutor(max_workers=12) as pool:
        bookings.extend(pool.map(register, range(40)))
        audit("baseline")
        events = [failover(s, pool) for s in (0, 1)]
    save("events", events)
    rows = []
    for file in (OUT / run).glob("*.csv"):
        with file.open(newline="") as stream:
            rows.extend(csv.DictReader(stream))
    actual = Counter((r["request_id"], r["course_id"], r["result"]) for r in rows)
    expected = Counter((b["body"]["request_id"], b["body"]["course_id"], "SUCCESS")
                       for b in bookings)
    if actual != expected or len(expected) != 300 or len({r["accept_node"] for r in rows}) != 2:
        raise RuntimeError("Waiting-room records do not match the test traffic")
    save("attempts", Counter(r["attempts"] for r in rows))
    (out / "replicas.log").write_text(compose("logs", "--no-color", *[
        f"inventory-shard{s}{suffix}" for s in (0,1) for suffix in ("","-b","-c")]))
    print("Passed", len(bookings), "bookings across two leader failures")

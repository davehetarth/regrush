"""
Experiment 3: what happens when the Raft leader dies during peak load.

One trial:
  1. Start one inventory shard as 3 Raft replicas, plus the router.
  2. Reset the waiting room and the inventory.
  3. Send students through the waiting room (Locust), and a light stream of
     registrations straight to the router (Benson's probe).
  4. Partway through, kill the leader (kill -9) and time how long until a new
     leader is elected.
  5. When the load ends, check every booking: the seats the inventory holds
     should equal the SUCCESS answers that clients got.

The sweep repeats this for several election timeouts. Two extra runs:
  - fill:    few seats, so popular courses sell out around the failover
             (checks there's no overbooking at the boundary).
  - no-raft: one plain shard, crashed and restarted the same way (the
             baseline: its seats live only in memory).

Run from loadtest/ with Docker running and nothing else on ports 8080-8084:
    .venv/bin/python exp3.py            # full sweep, about 15 minutes
    .venv/bin/python exp3.py --quick    # one short Raft trial + one no-raft trial
Results: results/exp3/summary.csv, plus one folder per trial. Charts: exp3_plot.py.
"""

import argparse
import csv
import json
import os
import shutil
import subprocess
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
INVENTORY_SRC = REPO / "inventory"
WAITING_ROOM_SRC = REPO / "waitingroom"
WORK = HERE / ".exp3"  # built binaries and process logs

ROUTER = "http://localhost:8081"
WAITING_ROOM = "http://localhost:8080"
COURSES = 10              # C000..C009, one shard owns them all
PLENTY_OF_SEATS = 1_000_000
FILL_SEATS = 1000         # per course: the hottest course sells out ~12 s in at 200/s
REPLICAS = {"n0": (8082, 9100), "n1": (8083, 9101), "n2": (8084, 9102)}  # name: (http, raft) ports
DRAIN_S = 8               # the waiting room retries a request for up to ~6 s


# --- small helpers -------------------------------------------------------------

def get_json(url, timeout=0.5):
    """GET url and parse the JSON, or None if anything goes wrong."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return json.load(resp)
    except Exception:
        return None


def post(url, timeout=10):
    req = urllib.request.Request(url, method="POST", data=b"")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status


def wait_until(check, timeout_s, every_s=0.05):
    """Call check() until it returns something truthy; return that, or raise."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        result = check()
        if result:
            return result
        time.sleep(every_s)
    raise TimeoutError(f"gave up after {timeout_s}s waiting for {check.__name__}")


def healthy(base_url):
    try:
        with urllib.request.urlopen(base_url + "/healthz", timeout=0.5) as resp:
            return resp.status == 200
    except Exception:
        return False


def spawn(args, log_path):
    """Start a process in the background, sending its output to log_path."""
    log = open(log_path, "w")
    return subprocess.Popen([str(a) for a in args], stdout=log, stderr=subprocess.STDOUT)


def build_binaries():
    WORK.mkdir(exist_ok=True)
    # CGO off: no C toolchain needed (and it avoids a cgo/xcrun problem on some Macs).
    env = {**os.environ, "CGO_ENABLED": "0", "GOFLAGS": "-buildvcs=false"}
    subprocess.run(["go", "build", "-o", WORK / "inventory", "."], cwd=INVENTORY_SRC, env=env, check=True)
    subprocess.run(["go", "build", "-o", WORK / "probe", "./probe"], cwd=INVENTORY_SRC, env=env, check=True)


# --- the two kinds of inventory under test ---------------------------------------

class RaftShard:
    """One shard replicated on 3 Raft nodes, with the router in front."""

    def __init__(self, election_timeout, seats):
        self.timeout = election_timeout
        self.seats = seats
        self.procs = {}

    def start(self):
        peers = ",".join(f"{name}=127.0.0.1:{raft}" for name, (_, raft) in REPLICAS.items())
        for name, (http, raft) in REPLICAS.items():
            self.procs[name] = spawn(
                [WORK / "inventory", "-shard-id=0", "-num-shards=1", f"-courses={COURSES}",
                 f"-capacity={self.seats}", f"-port={http}", f"-raft-id={name}",
                 f"-raft-addr=127.0.0.1:{raft}", f"-raft-peers={peers}", f"-raft-timeout={self.timeout}"],
                WORK / f"{name}.log")
        replica_urls = "|".join(f"http://localhost:{http}" for http, _ in REPLICAS.values())
        self.procs["router"] = spawn(
            [WORK / "inventory", "-mode=router", "-port=8081", f"-shard-urls={replica_urls}"],
            WORK / "router.log")
        wait_until(self.leader, 20)
        wait_until(lambda: healthy(ROUTER), 10)

    def leader(self):
        """Name of the replica that says it's the leader, or None."""
        for name, (http, _) in REPLICAS.items():
            if self.procs[name].poll() is not None:
                continue  # dead
            status = get_json(f"http://localhost:{http}/raft/status", timeout=0.2)
            if status and status.get("state") == "Leader":
                return name
        return None

    def fail(self):
        """Kill the leader. Returns (kill time, seconds until a new leader, who was killed)."""
        old = self.leader()
        killed_at = time.time()
        self.procs[old].kill()  # SIGKILL, like kill -9
        self.procs[old].wait()

        def new_leader():
            name = self.leader()
            return name if name and name != old else None

        wait_until(new_leader, 30, every_s=0.01)
        return killed_at, time.time() - killed_at, old

    def stop(self):
        for p in self.procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()


class PlainShard:
    """Baseline: one shard with no replicas. A failure is a crash, then a
    restart 3 s later; the restarted shard starts with every seat free."""

    restart_after_s = 3

    def __init__(self, seats):
        self.seats = seats
        self.procs = {}

    def _start_shard(self):
        self.procs["shard"] = spawn(
            [WORK / "inventory", "-shard-id=0", "-num-shards=1", f"-courses={COURSES}",
             f"-capacity={self.seats}", "-port=8082", "-strategy=lock"],
            WORK / "shard.log")
        wait_until(lambda: healthy("http://localhost:8082"), 10)

    def start(self):
        self._start_shard()
        self.procs["router"] = spawn(
            [WORK / "inventory", "-mode=router", "-port=8081", "-shard-urls=http://localhost:8082"],
            WORK / "router.log")
        wait_until(lambda: healthy(ROUTER), 10)

    def fail(self):
        killed_at = time.time()
        self.procs["shard"].kill()
        self.procs["shard"].wait()
        time.sleep(self.restart_after_s)
        self._start_shard()
        return killed_at, time.time() - killed_at, "shard"

    def stop(self):
        for p in self.procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()


# --- the waiting room (Docker) ----------------------------------------------------

def compose(*args):
    env = {**os.environ,
           "COMPOSE_PROFILES": "",                                 # no inventory in Docker:
           "WR_INVENTORY": "http://host.docker.internal:8081",     # use the one on this machine
           "WR_MODE": "global", "WR_ADMIT_RATE": "0"}              # one shared queue, no admission cap
    done = subprocess.run(["docker", "compose", *args], cwd=WAITING_ROOM_SRC, env=env,
                          capture_output=True, text=True)
    if done.returncode != 0:  # only show Docker's output when something went wrong
        raise RuntimeError(f"docker compose {' '.join(args)} failed:\n{done.stderr}")


def start_waiting_room(nodes):
    compose("up", "-d", "--build", "--scale", f"waiting-room={nodes}")
    wait_until(lambda: healthy(WAITING_ROOM), 60)
    time.sleep(6)  # nginx re-resolves the set of waiting-room containers every 5 s


# --- one trial ----------------------------------------------------------------------

def run_trial(label, shard, args, out_root, with_probe):
    out = out_root / label
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    print(f"### {label}", flush=True)

    for old_log in WORK.glob("*.log"):  # so this trial's folder gets only its own process logs
        old_log.unlink()
    shard.start()
    post(f"{WAITING_ROOM}/admin/reset?run={label}")  # waiting-room logs go to waitingroom/results/<label>/
    post(f"{ROUTER}/reset")

    locust = spawn([HERE / ".venv/bin/locust", "-f", HERE / "locustfile.py", "--headless",
                    "-H", WAITING_ROOM, "-u", args.rate, "-r", args.rate, "-t", f"{args.duration}s",
                    "--courses", COURSES, "--only-summary", "--exit-code-on-error", "0",
                    "--csv", out / "locust"], out / "locust.log")
    # The probe counts any HTTP 200 as a success, including FULL answers. So it only
    # runs when seats never run out; otherwise its FULLs would look like bookings.
    probe = None
    if with_probe:
        probe = spawn([WORK / "probe", f"-url={ROUTER}", f"-duration={args.duration}s", "-workers=2",
                       "-interval=20ms", f"-courses={COURSES}", f"-out={out / 'probe.csv'}"],
                      out / "probe.log")

    time.sleep(args.kill_at)
    killed_at, recovery_s, victim = shard.fail()
    print(f"    killed {victim}; recovered in {recovery_s * 1000:.0f} ms", flush=True)

    locust.wait()
    if probe:
        probe.wait()
    time.sleep(DRAIN_S)  # let the waiting room finish retrying in-flight requests
    audit = get_json(f"{ROUTER}/audit", timeout=10)
    shard.stop()

    shutil.copytree(WAITING_ROOM_SRC / "results" / label, out / "waitingroom")
    shutil.rmtree(WAITING_ROOM_SRC / "results" / label)
    for log in WORK.glob("*.log"):
        shutil.copy(log, out / log.name)
    (out / "audit.json").write_text(json.dumps(audit, indent=1))
    (out / "events.json").write_text(json.dumps(
        {"killed_at": killed_at, "recovered_at": killed_at + recovery_s, "victim": victim}))
    return summarize(out, killed_at, recovery_s, audit)


def summarize(out, killed_at, recovery_s, audit):
    """One row of summary.csv from a trial's files."""
    # What students saw: one waiting-room row per finished request.
    rows = []
    for f in (out / "waitingroom").glob("*.csv"):
        with open(f) as fh:
            rows += [r for r in csv.DictReader(fh) if r["done_us"]]
    results = [r["result"] for r in rows]
    end_to_end_ms = sorted((int(r["done_us"]) - int(r["arrival_us"])) / 1000 for r in rows)

    # What the probe saw at the router (fill runs have no probe).
    probe = []
    if (out / "probe.csv").exists():
        with open(out / "probe.csv") as fh:
            probe = list(csv.DictReader(fh))
    ok_times = sorted(int(p["t_unix_ms"]) for p in probe if p["ok"] == "true")
    longest_gap_ms = max((b - a for a, b in zip(ok_times, ok_times[1:])), default="")

    # Bookings: every SUCCESS a client got should be a seat the inventory holds.
    told_success = results.count("SUCCESS") + len(ok_times)
    held = sum(c["confirmed"] for c in audit["courses"])

    return {
        "recovery_ms": round(recovery_s * 1000),
        "router_gap_ms": longest_gap_ms,
        "probe_failed": len(probe) - len(ok_times) if probe else "",
        "students": len(rows),
        "success": results.count("SUCCESS"),
        "full": results.count("FULL"),
        "failed": results.count("FAILED"),
        "retried": sum(int(r["attempts"]) > 1 for r in rows),
        "p50_ms": round(percentile(end_to_end_ms, 0.50), 1),
        "p99_ms": round(percentile(end_to_end_ms, 0.99), 1),
        "max_ms": round(end_to_end_ms[-1] if end_to_end_ms else 0, 1),
        "told_success": told_success,
        "seats_held": held,
        "lost_bookings": told_success - held,  # > 0: a client was told SUCCESS for a seat that's gone
        "overbooked_sections": audit["overbooked_sections"],
    }


def percentile(sorted_values, p):
    if not sorted_values:
        return 0
    return sorted_values[min(len(sorted_values) - 1, int(p * len(sorted_values)))]


# --- the sweep ------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--timeouts", default="250ms,500ms,1s,2s", help="Raft election timeouts to sweep")
    parser.add_argument("--trials", type=int, default=3, help="trials per timeout")
    parser.add_argument("--rate", type=int, default=200, help="student arrivals per second")
    parser.add_argument("--duration", type=int, default=40, help="seconds of load per trial")
    parser.add_argument("--kill-at", type=float, default=15, help="seconds into the load to kill the leader")
    parser.add_argument("--nodes", type=int, default=2, help="waiting-room nodes")
    parser.add_argument("--quick", action="store_true", help="one short Raft trial and one no-raft trial")
    parser.add_argument("--only", default="", help="run only trials whose name contains this, e.g. fill; "
                                                   "their rows replace the old ones in summary.csv")
    args = parser.parse_args()

    plan = []  # (label, mode, timeout, seats, trial)
    if args.quick:
        args.duration, args.kill_at = 20, 8
        plan += [("exp3q-raft-500ms-t1", "raft", "500ms", PLENTY_OF_SEATS, 1),
                 ("exp3q-no-raft-t1", "no-raft", "", PLENTY_OF_SEATS, 1)]
    else:
        for timeout in args.timeouts.split(","):
            for trial in range(1, args.trials + 1):
                plan.append((f"exp3-raft-{timeout}-t{trial}", "raft", timeout, PLENTY_OF_SEATS, trial))
        plan += [("exp3-fill-500ms-t1", "fill", "500ms", FILL_SEATS, 1),
                 ("exp3-no-raft-t1", "no-raft", "", PLENTY_OF_SEATS, 1)]

    plan = [p for p in plan if args.only in p[0]]

    out_root = HERE / "results" / ("exp3-quick" if args.quick else "exp3")
    out_root.mkdir(parents=True, exist_ok=True)
    build_binaries()
    start_waiting_room(args.nodes)

    rows = []
    try:
        for label, mode, timeout, seats, trial in plan:
            shard = PlainShard(seats) if mode == "no-raft" else RaftShard(timeout, seats)
            try:
                row = run_trial(label, shard, args, out_root, with_probe=(mode != "fill"))
            finally:
                shard.stop()
            rows.append({"trial": label, "mode": mode, "election_timeout": timeout,
                         "seats_per_course": seats, "rate": args.rate, **row})
            print(f"    lost bookings {row['lost_bookings']}, overbooked {row['overbooked_sections']}, "
                  f"student p99 {row['p99_ms']} ms, failed {row['failed']}", flush=True)
            write_summary(out_root / "summary.csv", rows)  # after every trial, so a crash keeps what ran
    finally:
        compose("down")
    print(f"summary: {out_root / 'summary.csv'}")


def write_summary(path, rows):
    """Write rows to summary.csv, replacing older rows for the same trials and keeping the rest."""
    by_trial = {}
    if path.exists():
        with open(path) as fh:
            by_trial = {r["trial"]: r for r in csv.DictReader(fh)}
    by_trial.update({r["trial"]: r for r in rows})
    rows = list(by_trial.values())
    with open(path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()

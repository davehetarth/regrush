# RegRush load testing

Owner: Chaitanya. Locust load generator: students arriving at the waiting room.

- **Arrivals:** each Locust user is a stream of students arriving at random
  (Poisson) times, one per second on average, so `-u 200` means about 200 arrivals/s.
- **Courses:** each student picks a course with Zipf popularity (C000 is the hottest),
  the same distribution as `waitingroom/cmd/loadgen`.
- **Joining:** each student calls `POST /join` through nginx on `:8080`. A failed join
  (503 queue full, 502/504 from nginx, a network error) is retried with the same
  `request_id`, so the waiting room counts it once. The student gives up after
  `--max-attempts` tries (5).
- **Outcomes:** the generator doesn't wait for SUCCESS or FULL. The waiting room logs
  every request's outcome to `waitingroom/results/<run>/`, and `scripts/fairness.py`
  reads it from there. This keeps the arrival rate steady when the system slows down.

## Setup

```bash
cd loadtest
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
```

## Run once by hand

Start the stack first (see `waitingroom/README.md`), for example:

```bash
cd waitingroom
WR_INVENTORY=http://inventory-router:8081 COMPOSE_PROFILES=inventory docker compose up -d --build
```

Then, from `loadtest/`:

```bash
.venv/bin/locust -f locustfile.py --headless -H http://localhost:8080 \
  -u 100 -r 100 -t 30s --reset-run my-test
```

`--reset-run <label>` resets the waiting room and the inventory first, and logs the run
to `waitingroom/results/<label>/`. Analyse it with
`python3 waitingroom/scripts/fairness.py waitingroom/results/<label>`.

Options (`locust --help`, under "Custom arguments"): `--courses` (100), `--zipf` (1.2),
`--max-attempts` (5), `--reset-run`, `--inventory` (http://localhost:8081, used only for the reset).

## Experiment 1

`exp1_load.sh` is the `LOAD_CMD` for Ameir's `run_exp1.sh`:

```bash
cd waitingroom
export WR_INVENTORY=http://inventory-router:8081 COMPOSE_PROFILES=inventory
LOAD_CMD=../loadtest/exp1_load.sh scripts/run_exp1.sh                     # full sweep
LOAD_CMD=../loadtest/exp1_load.sh MODES=local NODES=2 RATES=50 TRIALS=1 \
  DURATION=15s scripts/run_exp1.sh                                        # quick check
```

Locust's own stats (request counts, client-side latency, errors over time) go to
`loadtest/results/<run>/`. They're kept out of `waitingroom/results/<run>/` because
`fairness.py` reads every CSV in that folder.

## Experiment 3: Raft leader failure during peak load

`exp3.py` runs every trial and `exp3_plot.py` draws the charts. Each trial:

1. Starts one inventory shard as 3 Raft replicas plus the router, on this machine.
   The waiting room (2 nodes, global mode, no admission cap) runs in Docker and
   calls the router through `host.docker.internal:8081`.
2. Resets both services, then sends 200 students/s through the waiting room (this
   Locust generator), plus a light stream straight to the router (Benson's `probe`).
3. At 15 s, kills the leader with `kill -9`, and times how long until a surviving
   replica reports itself leader.
4. After 40 s of load and an 8 s drain, checks every booking with the router's
   `/audit`: seats held should equal the SUCCESS answers clients got
   (waiting-room SUCCESS + probe successes).

| Run | What it is |
|---|---|
| `raft` | Election timeout 250 ms, 500 ms, 1 s and 2 s, 3 trials each |
| `fill` | 1,000 seats per course, so popular courses sell out around the failover: checks for overbooking at the boundary. Runs without the probe, which counts FULL answers as successes. |
| `no-raft` | Baseline: one plain shard, crashed and restarted 3 s later. Its seats live only in memory. |

```bash
cd loadtest
.venv/bin/pip install -r requirements.txt     # adds matplotlib
.venv/bin/python exp3.py --quick              # 2 short trials, ~2 min: checks the setup
.venv/bin/python exp3.py                      # full sweep, ~15 min
.venv/bin/python exp3_plot.py                 # recovery.png, timeline.png, table.md
```

Needs Docker running, Go, and ports 8080–8084 and 9100–9102 free. Everything lands
in `results/exp3/`: `summary.csv` (one row per trial), and per trial the
waiting-room logs, probe CSV, Locust stats, replica logs and the audit.

| Column | Meaning |
|---|---|
| `recovery_ms` | Kill → new leader elected (no-raft: kill → shard back up) |
| `router_gap_ms` | Longest stretch with no successful answer at the router (probe) |
| `retried`, `failed` | Students whose request the waiting room had to retry, or gave up on |
| `p99_ms`, `max_ms` | Students' end-to-end time, arrival to final answer |
| `lost_bookings` | SUCCESS answers given minus seats the inventory holds (should be 0) |

### Results (2026-12-13, one Mac, 200 students/s, 2 waiting-room nodes)

| Election timeout | Kill → new leader (mean of 3) | Students retried | Students failed | Lost bookings |
|---|---|---|---|---|
| 250 ms | 535 ms | 0 | 0 | 0 |
| 500 ms | 1,049 ms | 0 | 0 | 0 |
| 1 s | 2,302 ms | 0–128 | 0 | 0 |
| 2 s | 4,528 ms | 128 | 0 | 0 |
| fill (500 ms, courses sell out) | 1,128 ms | 0 | 0 | 0 (0 overbooked) |
| **no Raft** (crash + restart) | 3,081 ms | 128 | 0 | **4,414** |

- An election takes about **2.2 × the election timeout** (Raft waits a random 1–2 timeouts before running for leader).
- Router downtime and the slowest student matched the election time within 29 ms: students who arrive during an election wait for it, then finish together.
- Up to the router's 2 s retry window, the election is invisible to the waiting room (0 retries). Longer elections make the router answer RETRY, and the waiting room retries every in-flight call: 128 = 2 nodes × 64 in-flight.
- Without Raft, the restarted shard forgets every seat it sold: 4,414 students were told SUCCESS for seats that no longer exist.

Charts: `results/exp3/recovery.png`, `results/exp3/timeline.png`; per-trial table: `results/exp3/table.md`.

## Checks done (2026-12-12, one Docker host)

| Test | Result |
|---|---|
| 100 users, 20 s, 1 node | 107 arrivals/s, 0 failures; fairness drift 0; audit ok, 0 overbooked |
| 2 nodes, one killed mid-run | 0 client errors: nginx resent the killed node's requests to the other one (`proxy_next_upstream`); about 2% of joins took ~2 s |
| 1 node, down for 3 s mid-run | 43 joins got 502/504; all got in on a retry; 0 gave up |
| `run_exp1.sh` with `LOAD_CMD`, global and local, 2 nodes, 50/s | Both trials completed; local mode showed drift (mean 2.1, max 21) and global showed none, as expected |

Note: during a node failure, nginx hides the failure from clients. Client-side errors
appear only when every node is down.

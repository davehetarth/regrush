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

## Checks done (2026-12-12, one Docker host)

| Test | Result |
|---|---|
| 100 users, 20 s, 1 node | 107 arrivals/s, 0 failures; fairness drift 0; audit ok, 0 overbooked |
| 2 nodes, one killed mid-run | 0 client errors: nginx resent the killed node's requests to the other one (`proxy_next_upstream`); about 2% of joins took ~2 s |
| 1 node, down for 3 s mid-run | 43 joins got 502/504; all got in on a retry; 0 gave up |
| `run_exp1.sh` with `LOAD_CMD`, global and local, 2 nodes, 50/s | Both trials completed; local mode showed drift (mean 2.1, max 21) and global showed none, as expected |

Note: during a node failure, nginx hides the failure from clients. Client-side errors
appear only when every node is down.

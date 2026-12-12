# RegRush waiting room (admission control)

Owner: Ameir. This is the virtual waiting room in front of the seat inventory, and the component under test in **Experiment 1: fairness versus throughput as waiting-room nodes are added**.

```
Locust ──► nginx :8080 ──► waiting-room × N (:8090) ──POST /register──► inventory router :8081
                                 │
                               Redis  (arrival/admission counters, shared queue, request state)
```

1. `POST /join` stamps each request with a **global arrival sequence number and timestamp** from Redis. All nodes share this one counter and one clock, and it is the arrival order that fairness is measured against.
2. Each node admits requests at `-admit-rate` per second, with at most `-max-inflight` concurrent calls. Every admission takes a **global admission sequence number**.
3. An admitted request is forwarded to the inventory as `{request_id, student_id, course_id, arrival_ts}`.
   - `SUCCESS` and `FULL` are final.
   - `RETRY` (HTTP 503) and network errors are resent **with the same `request_id`**, using exponential backoff and jitter, up to `-max-attempts` tries (12 by default, which covers about 6 s of RETRY answers). After that the request is marked `FAILED`.
4. Fairness drift for a request is `|admission position − arrival position|`.

## The two admission modes (`-mode` / `WR_MODE`)

| mode | queue | ordering | cost |
|---|---|---|---|
| `global` | One FIFO in Redis shared by all nodes. Joining and popping are each a single atomic Lua script. | Admission follows arrival order exactly (drift 0). | Every admission is a Redis round trip, and Redis is a shared bottleneck and a single point of failure. |
| `local` | Each node keeps its own in-memory queue, ordered by arrival sequence. | Drift grows when nodes receive uneven load or have uneven backlogs. | No coordination to admit. Queued requests are lost if that node dies. |

The trade-off in Experiment 1 is the difference between these modes as N goes from 1 to 2 to 4.

## API (waiting room)

| | |
|---|---|
| `POST /join` `{"student_id","course_id"[,"request_id"]}` | `202 {"state":"WAITING","request_id","arrival_seq","estimated_position"}`. Poll `/status` for the outcome. |
| `POST /join?wait=1` | Holds the connection until the final result: `200 {"state":"SUCCESS"\|"FULL"\|"FAILED",...}`. If `-wait-timeout` (60 s) passes first, returns `202 WAITING`. |
| `GET /status/{request_id}` | `{state, arrival_seq, admit_seq, estimated_position, wait_ms, total_ms, attempts, node, admit_node}` |
| `POST /admin/reset?run=<label>` | Clears all waiting-room state on every node, and sends per-request logs to `results/<label>/`. **Call it before each trial, together with the inventory's `POST /reset`.** |
| `GET /admin/stats`, `GET /metrics`, `GET /healthz` | Node status, Prometheus metrics, and a health check. |

- **Duplicate joins:** sending the same `request_id` again returns the existing request, marked `"duplicate": true`. It is never queued twice, so client retries are safe.
- **Queue full:** when the queue is at `-max-queue`, the response is `503 {"state":"REJECTED"}` with `Retry-After: 1`.
- **Read `state`, not the HTTP code.**

## Running it

**Docker (the experiment setup).** Run these from `waitingroom/`. The `inventory` profile builds `../inventory`, with 2 shards and the router on :8081:

```bash
export WR_INVENTORY=http://inventory-router:8081 COMPOSE_PROFILES=inventory
docker compose up -d --build --scale waiting-room=4           # global mode, 4 nodes
WR_MODE=local docker compose up -d --scale waiting-room=4     # local mode
INV_STRATEGY=occ docker compose up -d                         # inventory strategy: lock (default) | occ
curl -XPOST 'localhost:8080/admin/reset?run=test1'; curl -XPOST localhost:8081/reset
curl -XPOST 'localhost:8080/join?wait=1' -d '{"student_id":"S1","course_id":"C007"}'
```

- **Inventory on the host instead** (started with `go run` as in `../inventory/README.md`): leave out both variables. The nodes then call `host.docker.internal:8081`.
- **Stub inventory:** `WR_INVENTORY=http://stub-inventory:8081 COMPOSE_PROFILES=stub`.
- **Local Prometheus:** add `monitoring` to `COMPOSE_PROFILES` (UI on :9090).

**Natively (development):**

```bash
docker run -d -p 6379:6379 redis:7-alpine
go run ./cmd/stubinventory                 # or the real router on :8081
go run . -mode global -port 8090 -node-id n1 -admit-rate 100
go run . -mode global -port 8091 -node-id n2 -admit-rate 100
go run ./cmd/loadgen -target http://localhost:8090 -rps 150 -duration 20s
```

## Experiment 1

```bash
WR_INVENTORY=http://inventory-router:8081 COMPOSE_PROFILES=inventory scripts/run_exp1.sh
                         # global and local × 1,2,4 nodes × 50,100,200 req/s × 3 trials × 5 min
MODES=local NODES="1 4" RATES=100 TRIALS=1 DURATION=30s scripts/run_exp1.sh   # quick pass
```

For each run, the script:
1. Scales the nodes.
2. Resets the waiting room and the inventory.
3. Generates load: the built-in open-loop `loadgen` (Poisson arrivals, Zipf course popularity), or Chaitanya's Locust via `LOAD_CMD`.
4. Saves the inventory's `/audit` result (overbooking check) to `results/<run>/audit.json`.
5. Appends a row to `results/summary-exp1.csv`.

`WR_ADMIT_RATE` (default 50/s per node in the script) models how many requests one node can admit per second. Total capacity is therefore N × rate, and the 1/2/4-node runs show whether adding nodes buys throughput.

`scripts/fairness.py results/<run>` reports, from the per-request CSVs:
- **Throughput:** admitted requests per second, and admissions per node.
- **Wait and end-to-end time:** p50/p95/p99, from the shared Redis clock.
- **Fairness:**
  - Mean, p95 and maximum **rank drift**, computed over admitted requests only.
  - The **share of out-of-order pairs** (normalized Kendall tau distance).
- **Results:** counts of SUCCESS, FULL and FAILED, and mean inventory attempts.

The same numbers are live in Prometheus:
- `wr_admitted_total`
- `wr_wait_seconds`, `wr_total_seconds`
- `wr_fairness_drift`
- `wr_queue_depth`
- `wr_completed_total{result}`
- `wr_inventory_calls_total{status}`, `wr_inventory_latency_seconds`, `wr_inventory_retries_total`

Every metric carries a `mode` label. The scrape config is in `deploy/prometheus.yml`.

### Smoke results (2026-12-04; not experiment data)

Real inventory (lock strategy, 2 shards), 2 nodes at 100/s each, 250 req/s offered: 199.7/s admitted, drift 0, 1061 SUCCESS, 0 FAILED. `/audit` ok, with 0 overbooked sections.

With the stub inventory:

| setup | throughput | drift mean / max | out-of-order pairs | overbooked |
|---|---|---|---|---|
| global, 2 nodes, 150 req/s offered, 50/s/node | 100/s | 0 / 0 | 0 | 0 |
| local, 2 nodes, 150 req/s offered, 50/s/node | 97/s | 18 / 46 | 1.3% | 0 |
| global, 4 nodes behind nginx, 300 req/s offered | 200/s | 0 / 0 | 0 | 0 |
| local, 4 nodes behind nginx, 300 req/s offered | 190/s | 50 / 149 | 1.9% | 0 |
| local, 2 nodes, deliberately uneven load (200/s and 50/s) | 127/s | 215 / 1008 | 8.5% | 0 |

## Notes for the team

- **Found in integration testing (Hetarth, Benson):** a restarted inventory shard loses its confirmed bookings.
  - **Test:** shard 1 was stopped for 3 s during a 200 req/s run, then restarted.
  - **Result:** the waiting room had 638 SUCCESS answers for shard 1's (odd-numbered) courses; after the restart the shard held only 376 confirmed seats. Shard 0 matched exactly (523 / 523).
  - **Why `/audit` misses it:** seat state and the record of seen `request_id`s are in memory. After a restart the shard can sell already-confirmed seats again, and `/audit` only sees the post-restart state.
  - This is the failure Raft replication should cover. It's also a good check for Experiment 3: compare the waiting room's SUCCESS log against the inventory after a failover.

- **Hetarth (inventory):**
  - `arrival_ts` is sent as **Unix milliseconds** from the shared Redis clock.
  - The waiting room reads `status` on every HTTP code, so RETRY-with-503 works as intended.
- **Chaitanya (harness):**
  - Target the load balancer at `:8080`.
  - For realistic client retries, resend `/join` with the same `request_id`.
  - Reset both services before each trial; `scripts/run_exp1.sh` shows the order.
- **Subrahmanya (deploy and observability):**
  - One container image, configured entirely through `WR_*` environment variables (see `config.go`).
  - Scraping: `deploy/prometheus.yml`.
- **Fault injection:** killing a node in `local` mode drops its queued requests. They stay `WAITING`, the CSV has no row for them, and nginx sends new traffic to the surviving nodes. In `global` mode, queued requests survive a node failure, because they live in Redis.

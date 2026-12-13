# RegRush seat inventory

Sharded seat inventory for RegRush. Each shard owns the courses where
`course number % num-shards == shard-id`. A router in front forwards each
registration to the right shard, so the waiting room only talks to the router.

```
waiting room ──▶ router :8081 ──┬──▶ shard 0 :8082  (C000, C002, ...)
                                └──▶ shard 1 :8083  (C001, C003, ...)
```

## Setup

```bash
go mod tidy                 # downloads the Prometheus client
go test -race -v ./...
```

## Run locally (2 shards + router, one terminal tab each)

```bash
go run . -shard-id=0 -num-shards=2 -port=8082 -strategy=lock
go run . -shard-id=1 -num-shards=2 -port=8083 -strategy=lock
go run . -mode=router -port=8081 -shard-urls=http://localhost:8082,http://localhost:8083
```

All shards must use the same `-num-shards`, `-courses` and `-strategy`, and the router's
`-shard-urls` must be listed in shard-id order.

Single instance, no router: `go run . -port=8081`

## Endpoints (router and shards)

| Method | Path        | Purpose |
|--------|-------------|---------|
| POST   | `/register` | Claim a seat. Returns `SUCCESS`, `FULL` or `RETRY`. |
| GET    | `/audit`    | Overbooking check. On the router, combines all shards. `ok: true` means none. |
| GET    | `/stats`    | Counters (per shard on the router). |
| POST   | `/reset`    | Restore all seats (all shards on the router). Between trials only. |
| GET    | `/metrics`  | Prometheus metrics. |
| GET    | `/healthz`  | Liveness check. |

```bash
curl -X POST localhost:8081/register \
  -d '{"request_id":"r1","student_id":"s1","course_id":"C000","arrival_ts":1733200000000}'
curl localhost:8081/audit
```

A repeated `request_id` never books a second seat. If a shard is unreachable, the router
returns `RETRY` (HTTP 503), and retrying is safe for the same reason.

## Strategies

- `lock`: one mutex per course; requests for a course run one at a time.
- `occ`: optimistic concurrency with a version number and compare-and-swap. Conflicts retry
  up to `-occ-max-attempts` times, then return `RETRY`.

## Metrics

| Metric | Meaning |
|--------|---------|
| `regrush_inventory_register_total{strategy,status}` | Answers per status |
| `regrush_inventory_register_duration_seconds{strategy}` | Shard latency histogram (p50/p95/p99) |
| `regrush_inventory_occ_conflicts_total` | Failed CAS attempts (OCC only) |
| `regrush_router_forward_duration_seconds{shard}` | Router → shard round trip |
| `regrush_router_shard_errors_total{shard}` | Requests a shard couldn't receive |

## Raft replication (one shard, 3 replicas)

Each registration or reset becomes a Raft log entry. Once a majority of the 3 replicas has it,
every replica applies it in the same order. Logs are in memory: a
killed node rejoins empty and the leader catches it up.

```bash
./scripts/raft-cluster.sh start 500ms     # 3 replicas (:8082-8084) + router :8081
./scripts/raft-cluster.sh status          # who is leader
go run ./probe -duration=30s -out=run.csv # steady load; prints the longest gap with no success
./scripts/raft-cluster.sh kill-leader     # run this while the probe is going
./scripts/raft-cluster.sh restart n0      # bring the killed node back
curl localhost:8081/audit                 # ok: true means no overbooking
./scripts/raft-cluster.sh stop
```

## Next

Seat escrow (strategy 3), if time allows.

## Experiment 2: locking vs. optimistic concurrency under contention

The benchmark is built into the same program (`exp2.go`); charts come from `plot_exp2.py`.

**In-process** (isolates the concurrency strategy; runs both strategies, ~1–2 min):

```bash
go run . -mode=exp2                    # writes results/exp2_inproc.csv
```

**Through the router** (includes HTTP cost; run once per strategy). Start the shards with
enough seats that sections never fill, plus the router, then:

```bash
go run . -shard-id=0 -num-shards=2 -port=8082 -capacity=1000000 -strategy=lock
go run . -shard-id=1 -num-shards=2 -port=8083 -capacity=1000000 -strategy=lock
go run . -mode=router -port=8081 -shard-urls=http://localhost:8082,http://localhost:8083
go run . -mode=exp2-http               # writes results/exp2_http_lock.csv
# restart both shards with -strategy=occ, then run exp2-http again
```

**Charts and summary:**

```bash
python3 plot_exp2.py results
```

| Sweep | What changes | What it shows |
|-------|--------------|---------------|
| contention | 64 clients; demand spread over 100 → 20 → 5 → 1 course | How each strategy degrades as requests concentrate |
| scaling | one hot course; 1 → 128 clients | Where the hot course saturates; how CAS conflicts grow |
| fill | one hot course with 30 seats (in-process) | Correctness at the boundary: exactly 30 bookings |

Every trial starts from a fresh (or reset) inventory and ends with an overbooking audit.
Clients that get `RETRY` resend with the same `request_id` (up to 100 times), and latency
includes those retries. Defaults: 3 trials, 100,000 requests per trial in-process, 20,000 over HTTP.

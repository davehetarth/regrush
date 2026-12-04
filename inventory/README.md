# RegRush seat inventory

Sharded seat inventory for RegRush. Each shard owns the courses where
`course number % num-shards == shard-id`. A router in front forwards each
registration to the right shard, so the waiting room only talks to the router.

```
waiting room ──▶ router :8081 ──┬──▶ shard 0 :8082  (C000, C002, ...)
                                └──▶ shard 1 :8083  (C001, C003, ...)
```

## Setup (requires Go 1.26+)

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

## Next

Seat escrow (strategy 3), if time allows.

# RegRush seat inventory

Seat inventory service for RegRush. No external dependencies (Go standard library only).

## Run

```bash
go run . -strategy=lock          # or -strategy=occ
go run . -port=8081 -courses=100 -capacity=30 -occ-max-attempts=10
```

Course IDs are `C000` to `C099` with the defaults.

## Test (run with the race detector)

```bash
go test -race -v ./...
```

## Endpoints

| Method | Path        | Purpose |
|--------|-------------|---------|
| POST   | `/register` | Claim a seat. Returns `SUCCESS`, `FULL` or `RETRY`. |
| GET    | `/audit`    | Checks every course for overbooking. `ok: true` means none. |
| GET    | `/stats`    | Request, success, full, retry and attempt counters. |
| POST   | `/reset`    | Restore all seats. Run between trials, not during load. |
| GET    | `/healthz`  | Liveness check. |

```bash
curl -X POST localhost:8081/register \
  -d '{"request_id":"r1","student_id":"s1","course_id":"C000","arrival_ts":1733200000000}'
curl localhost:8081/audit
```

A repeated `request_id` never books a second seat: it returns the original answer,
or `RETRY` if the original is still being processed.

## Strategies

- `lock`: one mutex per course, so requests for a course are handled one at a time.
- `occ`: optimistic concurrency with a version number and compare-and-swap. Conflicts retry
  up to `-occ-max-attempts` times, then return `RETRY`. `attempts` in `/stats` minus
  `requests` shows how many conflicts happened.

## Next

Prometheus metrics, sharding across instances, seat escrow.

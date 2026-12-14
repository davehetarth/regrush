# RegRush

When course registration opens, thousands of students can compete for the same
few seats. RegRush explores how much traffic a registration service can handle
while preserving arrival order and preventing overbooking.

nginx distributes requests across waiting rooms. They admit students from a
shared Redis queue or from separate local queues. The inventory router directs
each course to its owning shard. Optional Raft replication lets a shard keep
accepting registrations after a leader failure.

## Run locally

From the repository root with Docker Compose and Linux containers, run

```powershell
docker compose -f deploy/compose.yaml up -d --build --wait --scale waiting-room=2
$body = @{student_id='s1'; course_id='C001'; request_id=[guid]::NewGuid().ToString()} | ConvertTo-Json
Invoke-RestMethod 'http://localhost:8080/join?wait=1' -Method Post -ContentType 'application/json' -Body $body
Invoke-RestMethod http://localhost:8081/audit
```

Expect `SUCCESS` for an available seat. If the reply is `WAITING` or `ADMITTED`,
poll `GET /status/<request_id>` on port 8080. Reuse the same ID for retries.
Open [Grafana](http://localhost:3000) or [Prometheus](http://localhost:9090/targets).
See the [deployment guide](deploy/README.md) for login, reset and scaling instructions.

Stop with `docker compose -f deploy/compose.yaml down`. Inventory lives in
memory. Stopping all replicas loses bookings even with Raft.

## Components

| Folder         | Component                          | Owner       |
|----------------|------------------------------------|-------------|
| `inventory/`   | Sharded seat inventory             | Hetarth     |
| `waitingroom/` | Virtual waiting room               | Ameir       |
| [inventory/raft.go](inventory/raft.go) | Raft replication and failover | Benson |
| `loadtest/`    | Load simulation and fault injection| Chaitanya   |
| `deploy/`      | Docker, Prometheus, Grafana        | Subrahmanya |
| `docs/`        | Reports and writeups               | Everyone    |

## Waiting room → inventory interface

`POST /register` on the inventory service (port 8081)

Example request and response

```json
{"request_id":"r1","student_id":"s1","course_id":"C001","arrival_ts":0}
```

```json
{"status":"SUCCESS","request_id":"r1"}
```

`FULL` means no seats remain. A temporary failure can return HTTP 503 with
`RETRY`. The public waiting-room endpoint uses `state` for its response.

## Experiments

1. [Fairness and throughput across waiting-room counts](waitingroom/results/README.md)
2. [Locking and optimistic concurrency under contention](inventory/README.md)
3. [Recovery after a Raft leader failure](loadtest/README.md)

The [deployment results](docs/deployment/README.md) cover the integrated stack,
load generator limits and a two-shard failover check.

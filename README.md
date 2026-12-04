# RegRush

A distributed course-registration service that stays fast, fair, and correct when
thousands of students register at the same moment.

## Components

| Folder         | Component                          | Owner       |
|----------------|------------------------------------|-------------|
| `inventory/`   | Sharded seat inventory             | Hetarth     |
| `waitingroom/` | Virtual waiting room               | Ameir       |
| `raft/`        | Raft replication and failover      | Benson      |
| `loadtest/`    | Load simulation and fault injection| Chaitanya   |
| `deploy/`      | Docker, Prometheus, Grafana        | Subrahmanya |
| `docs/`        | Reports and writeups               | Everyone    |

## Waiting room → inventory interface

`POST /register` on the inventory service (port 8081)

Request: `{"request_id", "student_id", "course_id", "arrival_ts"}`
Response: `{"status": "SUCCESS" | "FULL" | "RETRY", "request_id"}`

## Experiments

1. Fairness vs. throughput as waiting-room nodes grow
2. Locking vs. optimistic concurrency vs. seat escrow under contention
3. Recovery time when the Raft leader fails during peak load

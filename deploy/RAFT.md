# Two-shard Raft deployment

Run from the repository root with Docker Compose and Python 3.10+. The optional raft.yaml overlay gives each inventory shard three voting replicas. The router tries replicas within each shard in shard-ID order. C000 belongs to shard 0 and C001 to shard 1. Each group reuses the IDs n0, n1 and n2 and has a separate peer list on the Docker network. The original shard service is n0, suffix -b is n1 and -c is n2.

Raft serializes writes with the lock strategy. INV_CAPACITY controls seats per course and RAFT_TIMEOUT defaults to 500ms. The quorum is two voters per shard. Raft logs, snapshots and inventory live in memory. Stopping the whole cluster loses bookings. Keep the normal deployment and this stack on separate ports or run them at different times.

## Automated check

Start Docker Desktop and leave ports 18080, 18081, 18100–18105, 19090 and 13000 free. The driver uses the dedicated regrush-raft-check project with two waiting rooms, global admission and 100,000 seats per course. The six replica HTTP ports are loopback-only and specific to the check.

```powershell
python deploy/check_raft.py
```

The driver creates 40 baseline bookings. For each shard in turn it kills the current leader, submits 120 registrations across both shards during the failure test, waits for a replacement, replays previously confirmed IDs for the affected shard directly through the router and verifies per-course totals. It sends ten more registrations with the leader offline and checks replication indexes after restart. The two waiting rooms should log exactly 300 unique successful requests in total. A retry can succeed without allocating another seat.

Inspect [Grafana](http://localhost:13000/d/regrush-raft/regrush-raft) and [Prometheus](http://localhost:19090/targets). The dashboard shows six replica targets and two leaders when healthy. Five-second scrapes cannot measure precise election times. The check includes Docker overhead and intentionally waits for monitoring samples. Use the separate loadtest/exp3.py experiment for election timing.

Evidence is under deploy/.validation/raft-TIMESTAMP and deploy/.validation/results/raft-TIMESTAMP. The stack stays up for inspection. Stop it before rerunning, including after a failed check.

```powershell
docker compose -p regrush-raft-check --env-file deploy/validation.env -f deploy/compose.yaml -f deploy/validation.yaml -f deploy/raft.yaml -f deploy/raft-check.yaml down
```

## Manual deployment

Use a fresh project and separate results directory. The default HTTP ports are 8080 for nginx, 8081 for inventory, 9090 for Prometheus and 3000 for Grafana. Wait for both elections before sending requests. The dashboard is also provisioned on the default stack, where Raft is inactive.

```powershell
$env:WR_RESULTS_PATH = "./.validation/manual-raft"
docker compose -p regrush-raft -f deploy/compose.yaml -f deploy/raft.yaml up -d --build --wait --scale waiting-room=2
Invoke-RestMethod http://localhost:8081/audit
```

When finished, stop the manual deployment.

```powershell
docker compose -p regrush-raft -f deploy/compose.yaml -f deploy/raft.yaml down
Remove-Item Env:WR_RESULTS_PATH
```

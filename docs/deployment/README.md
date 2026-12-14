# RegRush deployment results

**At peak concurrency, two waiting rooms had the shortest server-side delay. Throughput ranges overlapped across all three configurations.** These deployment checks complement the team's [fairness](../../waitingroom/results/README.md), [inventory](../../inventory/README.md) and [leader election](../../loadtest/README.md) experiments.

## 12 December 2026 · Integration baseline

At 07:25 ET we ran six 30-second checks on Docker Desktop. The Go generator targeted 200 arrivals/s with Zipf popularity (exponent 1.2). Each queue mode ran once with one, two and four rooms. Two lock-based shards each served 50 courses with 100,000 seats per course. Admission was uncapped. Another stack was running on the same host.

All 35,982 successful registrations matched inventory totals across the [six trials](baseline.csv). Global FIFO preserved admission rank. Local queues showed drift even at one room, so replica count alone cannot explain it. These runs established that the services worked together at modest load.

## 12 December · Waiting-room saturation

**Question.** With inventory fixed, can more rooms process more registrations or reduce queueing? A pilot hit nginx upstream connection exhaustion. We enabled persistent upstream connections and disabled access logging in the validation stack before collecting the comparison below. The [standard stack](../../deploy/README.md) retains its original nginx configuration.

**Setup.** The 20:04 ET batch used one host with 16 logical CPUs and about 7.4 GiB available to Docker. Four Locust workers shared the host with nginx, Redis, the rooms, the inventory router, two OCC shards and monitoring. The system offered 100 courses with one million seats each. The global queue had no admission rate cap. Each room allowed 64 concurrent inventory calls, so adding rooms also increased that limit.

We rotated room counts across three rounds. Every sweep increased concurrency from 200 to 500, 1,000, 2,000 and 4,000 users. Each level lasted ten seconds. We measured seconds 3–9, excluding the endpoint. Stages shared state within a sweep. The driver reset the queue and inventory between sweeps. Each student selected a course with Zipf exponent 1.2. A user waited an average of one second after each task, so slower responses reduced the offered rate.

![Median completed registrations and server p95](scaling.png)

*Points show medians across three runs. Throughput bars show the observed range. The right panel uses a logarithmic time scale.*

| Rooms at 4,000 users | First attempts/s | Completions/s (range) | Server p95 | HTTP join p95 | Speedup | Efficiency |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 3,049 | 3,089 (2,724–3,094) | 282 ms | 387 ms | 1.00× | 100% |
| 2 | 2,807 | 2,789 (2,788–3,295) | 49 ms | 468 ms | 0.90× | 45% |
| 4 | 3,020 | 3,024 (2,743–3,147) | 81 ms | 353 ms | 0.98× | 24% |

At 2,000 users all three configurations completed roughly 2,000 registrations/s. At 4,000 users, two rooms received fewer first attempts and had the slowest join p95 despite the shortest server p95. The client timer ends at the HTTP acknowledgment. The server timer runs from queue arrival to the final result. They overlap. Requests can cross window boundaries. Speedup divides median throughput by the one-room median at equal concurrency. Efficiency divides speedup by room count.

Across nine full sweeps the inventory confirmed 623,972 bookings and the client recorded 622,993 successful responses. All audits passed, with zero rank drift and no recorded HTTP failures. The gap of 979 (0.16%) may include interrupted observations at shutdown. The HTTP samples lack booking IDs, so the cause remains unresolved.

[Summary](summary.csv) · [45 windows](stages.csv) · [Nine audits and response counts](trials.csv) · [Reproduction guide](../../deploy/SATURATION.md)

![Sampled CPU and memory at 4,000 users](resources.png)

*Locust consumed about four cores. The [resource samples](resources.csv) cover a wider nine-second window to accommodate five-second scrapes. Grafana's [registration](grafana-registration.png) and [inventory](grafana-inventory.png) views show the run sequence in UTC. Their rolling rates include idle time.*

### Six-worker check

We increased the generator to six workers for one sweep per configuration. At 4,000 users, the backlog grew in every case.

| Rooms | First attempts/s | Completed/s | Queue at start → end | Server p95 |
|---:|---:|---:|---:|---:|
| [1](control-201608.csv) | 3,892 | 2,503 | 4,492 → 12,691 | 3.71 s |
| [2](control-204144.csv) | 3,928 | 3,143 | 2,814 → 7,478 | 2.18 s |
| [4](control-204144.csv) | 3,856 | 2,619 | 4,624 → 11,984 | 3.30 s |

Two rooms completed about 26% more registrations per second than one in this check. Four rooms did not sustain the gain. The shared host and short, sequential stages limit attribution. Repeat steady loads with a separate generator to estimate sustained capacity.

## 13 December · Two-shard failover

At 17:31 ET the [Compose check](../../deploy/RAFT.md) used two waiting rooms and three in-memory Raft voters per shard. Raft serializes writes using locking. We began with 40 bookings and killed each shard's elected leader in turn, restoring the group before the next failure. Each cycle submitted 120 registrations during the failure test and ten more before restart.

![Leader changes and replica health](grafana-raft.png)

*Each dip in reachability marks a different replica outage. Five-second scrapes cannot resolve election duration. See the [event log](events.json) for the full test intervals.*

Shard 0 changed from n0 to n2 and shard 1 from n1 to its own n2. The [audit snapshots](failover.csv) show that replaying confirmed IDs left seat totals unchanged at 160 and 290. All 300 requests succeeded, including 24 that took two attempts. Each course held 150 seats and both restored replicas caught up. No overbooking or lost confirmations appeared in this test. All replicas ran on one host. A total restart loses the in-memory state.

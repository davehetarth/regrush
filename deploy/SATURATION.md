# RegRush deployment benchmark

Run from the repo root on an idle Docker Desktop host with Docker Compose, Python 3.10+ and matplotlib. This resets Redis and inventory in the **regrush-validation** project between trials. Avoid concurrent validation jobs. The default deployment uses separate ports and volumes.

```powershell
docker compose -p regrush-validation --env-file deploy/validation.env -f deploy/compose.yaml -f deploy/validation.yaml build waiting-room inventory-router inventory-shard0 inventory-shard1
python deploy/saturation.py --pilot --levels 200,500
python deploy/saturation.py
```

Use the full sweep's timestamp printed after `Starting` (the portion before `-sweep`) in place of BATCH. Export before stopping Prometheus. Files go to a sibling of the repository named `RegRush saturation BATCH`. The optional worker control has a separate timestamp. Use measure.py on that batch separately.

```powershell
python deploy/measure.py BATCH
python deploy/plot_saturation.py BATCH
python deploy/saturation.py --pilot --workers 6 --pilot-rooms 1 2 4
```

Open [registration](http://localhost:13000/d/regrush-registration/regrush-registration) and [inventory](http://localhost:13000/d/regrush-inventory/regrush-inventory) in Grafana. Set an absolute time range from the first start to the last stop in stages.csv (Unix seconds) plus 15 seconds on either side. Dashboard rates use longer windows than the stage measurements. Inspect [Prometheus targets](http://localhost:19090/targets) while the collector runs. After saving evidence, stop only this project and preserve its volumes.

```powershell
docker compose -p regrush-validation --env-file deploy/validation.env -f deploy/compose.yaml -f deploy/validation.yaml down
```

## What changes across trials

The driver runs three rounds with 1/2/4, 2/4/1 and 4/1/2 waiting rooms. Each room has 64 in-flight slots, unlimited admission rate and the same Redis global queue. Increasing the room count also increases total in-flight capacity. Two shards run OCC with 100 courses, a million seats each, and shard URLs ordered by ID. The validation nginx upstream uses dynamic DNS and persistent HTTP connections. The validation listener suppresses access logs. The ordinary deployment retains its original nginx configuration.

Each sweep starts with empty inventory and queue. Four Locust workers run the existing Student task (Zipf 1.2, up to five attempts per student) at 200, 500, 1,000, 2,000 and 4,000 users. Each level lasts ten seconds and builds on the previous one. After the last level, the shape requests zero users for eight seconds. Users wait an average of one second **after** a task. Higher response times reduce the offered rate. A user count is a concurrency setting.

## Reading the evidence

- stages.csv uses seconds 3 through 9 (exclusive upper bound) of each level to reduce ramp and shutdown effects. Offered rate counts recorded first attempts by estimated start time. Accepted rate counts server arrivals. Completed rate counts successful outcomes by completion time. These can differ as work crosses window boundaries.
- HTTP join p95 measures client response time including retries as separate observations. Server p95 measures arrival to final outcome for arrivals in the window, even if they finish later. Queue depth counts arrivals awaiting admission. Rank drift is the absolute difference between arrival and admission ranks over a drained sweep.
- trials.csv covers entire sweeps, including ramps. The gap is confirmed seats minus client-observed successful HTTP responses. Worker shutdown can interrupt observation. The logs do not link individual HTTP samples to booking IDs. Check the gap separately from explicit HTTP failures.
- measure.py checks distinct request IDs, per-course inventory totals, all SUCCESS outcomes and the set of active accepting rooms. Raw worker files, service CSVs, audit snapshots and Locust logs are in raw/. Prometheus range samples are in prometheus.json.
- summary.csv gives medians of three runs and throughput ranges. Speedup divides median completions per second by the single-room median at the same user count. Efficiency divides speedup by the room count. These are workload-specific ratios. Resource samples use seconds 1 to 10 at each level to accommodate the five-second scrape interval.
- The shared host, short stages, load generator, Redis, router and two shards can all limit throughput. Repeat longer trials on separate hosts before extrapolating to a cluster. This benchmark does not exercise Raft failover or autoscaling.

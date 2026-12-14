# RegRush local deployment

Run these commands from `deploy/` in PowerShell with Docker Desktop in Linux
container mode. Use this stack on its own, since the standalone waiting-room
Compose project uses some of the same host ports.

Clients enter through nginx on port 8080. Each waiting room uses the same Redis
and calls the inventory router, which sends even and odd courses to separate
shards. Redis and inventory are ephemeral. The base stack runs without Raft.

For [saturation testing](SATURATION.md) or [replicated deployment and failover](RAFT.md),
follow the linked guides from the repository root. Both checks use the same
loopback ports, so run them separately. See [deployment results](../docs/deployment/README.md)
for measurements and limitations.

```powershell
docker compose up -d --build --wait --scale waiting-room=1
docker compose ps
```

The router is at http://localhost:8081, Prometheus at http://localhost:9090,
and Grafana at http://localhost:3000. Grafana's local default login is
`admin` / `admin`; it may ask you to change the password. These services are
bound to localhost and this configuration is intended for local experiments.
To choose another initial login, set `$env:GRAFANA_USER` and
`$env:GRAFANA_PASSWORD` before the first start. Grafana retains its account in
the `grafana-data` volume, so changing those variables later does not reset it.

## Scaling and monitoring

Between trials, stop arrivals and let outstanding requests finish. Choose a
replica count and run the command again with 1, 2 or 4. Allow about 15 seconds
for nginx and Prometheus to discover new replicas, then verify the target count.

```powershell
$env:WR_MODE = 'global'       # or local (one queue per replica)
$env:WR_ADMIT_RATE = '0'      # unlimited, or e.g. 50 admissions/sec per replica
$env:INV_CAPACITY = '30'      # seats per course, both shards
docker compose up -d --wait --scale waiting-room=4
(Invoke-RestMethod http://localhost:9090/api/v1/targets).data.activeTargets |
  Select-Object scrapeUrl,health,lastError
docker compose stats --no-stream
```

Keep inventory settings and offered load fixed when comparing replica counts.
Changing capacity or strategy recreates shards and loses their bookings.
Scale before resetting both services. In local mode removing a busy replica
loses its pending queue. Run the reset commands below after changing topology.

Open [RegRush Registration](http://localhost:3000/d/regrush-registration)
and [RegRush Inventory](http://localhost:3000/d/regrush-inventory).
Prometheus scrapes every five seconds. Rates and estimated percentiles use a
rolling minute. Idle intervals or outcomes that have never occurred may be blank.
Shared queue depth uses the maximum across replicas to avoid double counting.
The nginx count includes monitoring requests. Use waiting-room outcomes for
registration results, and check `redis_up` and `nginx_up` are 1 in Prometheus.
The Go panels track application processes. To populate the container panels,
run `python container_stats.py` in a second terminal in this directory while
collecting measurements. Use the same Compose project and environment as the
stack. This reads Docker stats on the host and publishes only CPU cores and
memory through nginx's internal port. Press Ctrl+C to stop. Samples expire
from the panels after 30 seconds. The scrape target alone only indicates
that nginx is reachable. Check `time() - regrush_container_sample_seconds`
in Prometheus for sample age. If upgrading a running stack, run Compose up
again to mount the stats directory, then `docker compose restart prometheus`
to load the new scrape job.

## Isolated validation

With Python 3 and Docker Desktop running, use `python validate.py` from here.
It uses a dedicated Compose project, reinitializes only that project's trial
state and writes under `.validation/results`. Allow several minutes.
The validation project publishes nginx on 18080, inventory on 18081,
Prometheus on 19090 and a local viewer dashboard on 13000.
The regular stack keeps its existing login and ports.

Each mode runs once at 1, 2 and 4 replicas. A separate loadgen container
targets 200 arrivals/s for 30 seconds with Zipf popularity and no admission
cap. Both lock shards use 100,000 seats per section to avoid sold-out sections.
These are short functional checks on one Docker host. Run repeated trials at
additional rates before drawing capacity conclusions. The final check uses a
small queue and pauses service by stopping and starting the test router.
This tests retries, not Raft. The script leaves validation services available
for inspection. To stop them without deleting monitoring history:

```powershell
docker compose -p regrush-validation --env-file validation.env -f compose.yaml -f validation.yaml down
```

For report figures, install Matplotlib in your Python environment and run
`python plot_validation.py .validation/results/<batch>.csv` with the actual
summary filename. The output folder includes client percentiles, queue timings,
admission rates and audit counts. Compare runs with these CSVs because the
one-minute dashboard rates include idle time between 30-second trials.

## Through nginx

```powershell
$body = @{student_id='s1'; course_id='C001'; request_id=[guid]::NewGuid().ToString()} | ConvertTo-Json
$reply = Invoke-RestMethod 'http://localhost:8080/join?wait=1' -Method Post -ContentType 'application/json' -Body $body
$reply
Invoke-RestMethod "http://localhost:8080/status/$($reply.request_id)"
(Invoke-RestMethod http://localhost:8081/audit).courses | Where-Object course_id -eq C001
```

Expect SUCCESS with an available seat. Poll status if still WAITING or ADMITTED.
FULL is a completed request for a sold-out course. For a short traffic check:

```powershell
docker compose exec -T waiting-room loadgen -target http://lb -rps 20 -duration 20s
```

This generator shares resources with a waiting room. For measurements, run the
team's load harness separately against http://localhost:8080.

## Direct inventory smoke test

```powershell
Invoke-RestMethod http://localhost:8081/healthz
$body = @{request_id='smoke-1'; student_id='s1'; course_id='C001'; arrival_ts=0} | ConvertTo-Json
Invoke-RestMethod http://localhost:8081/register -Method Post -ContentType 'application/json' -Body $body
Invoke-RestMethod http://localhost:8081/audit
Invoke-RestMethod http://localhost:8081/stats
```

The registration should return `SUCCESS`, the audit should report `ok: true`,
and router stats should show a registration on shard 1 (`C001` is odd). Use a
new request ID for each new registration; repeating an ID is an idempotent retry.
The individual `/healthz` endpoint reports process liveness, not readiness of
its dependencies. In Prometheus, open Status > Targets and check that the router
and both shards are UP. In Grafana, open the provisioned **RegRush Inventory**
dashboard. Some graphs need requests and at least two scrapes to show a rate.

For a fresh trial, drain traffic and reset both services. Use a unique label
to preserve earlier CSVs. Wait for the nodes to switch logs before sending load.

```powershell
$run = Get-Date -Format 'yyyyMMdd-HHmmss-fff'
Invoke-RestMethod "http://localhost:8080/admin/reset?run=$run" -Method Post
Invoke-RestMethod http://localhost:8081/reset -Method Post
Start-Sleep -Seconds 1
```

After the trial drains, save the audit alongside the per-node CSVs and run
Ameir's analysis with Python 3. Resetting seats does not clear Prometheus history.

```powershell
Invoke-RestMethod http://localhost:8081/audit | ConvertTo-Json -Depth 6 | Set-Content -Encoding ascii "../waitingroom/results/$run/audit.json"
python ../waitingroom/scripts/fairness.py "../waitingroom/results/$run"
```

To try optimistic concurrency instead of the default locking strategy:

```powershell
$env:INV_STRATEGY = 'occ'
docker compose up -d --wait --scale waiting-room=4
```

Both shards must use the same strategy. Inventory state is held in memory and is
lost when an unreplicated shard restarts. The optional Raft overlay tolerates
one failed replica per shard while the other two retain their state.
`/audit` checks current inventory and cannot detect bookings lost on restart.

Stop the stack with `docker compose down`. Prometheus and Grafana retain data in
named Docker volumes; `docker compose down -v` also deletes those volumes.

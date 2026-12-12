# Inventory deployment

This local experiment stack runs the inventory router, two shards, Prometheus,
and Grafana. It does not include the waiting room yet. Run commands below from
`deploy/` in PowerShell, with Docker Desktop running in Linux container mode.

```powershell
docker compose up -d --build
docker compose ps
```

The router is at http://localhost:8081, Prometheus at http://localhost:9090,
and Grafana at http://localhost:3000. Grafana's local default login is
`admin` / `admin`; it may ask you to change the password. These services are
bound to localhost and this configuration is intended for local experiments.
To choose another initial login, set `$env:GRAFANA_USER` and
`$env:GRAFANA_PASSWORD` before the first start. Grafana retains its account in
the `grafana-data` volume, so changing those variables later does not reset it.

## Smoke test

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

For a fresh trial, stop sending traffic and reset the inventory:

```powershell
Invoke-RestMethod http://localhost:8081/reset -Method Post
```

To try optimistic concurrency instead of the default locking strategy:

```powershell
$env:INV_STRATEGY = 'occ'
docker compose up -d --build
```

Both shards must use the same strategy. Inventory state is held in memory and is
lost when a shard restarts; this stack does not provide Raft or durability.
`/audit` checks current inventory and cannot detect bookings lost on restart.

Stop the stack with `docker compose down`. Prometheus and Grafana retain data in
named Docker volumes; `docker compose down -v` also deletes those volumes.

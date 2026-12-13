# Runbook: GPU Job Broker

How to run the broker day to day. The service is one process with two SQLite files on a
persistent volume (`DATABASE_PATH`, `PROVIDER_DATABASE_PATH`).

## Service levels (proposed)

| What | Target | Measured by |
|---|---|---|
| API available | 99.5% of scrapes over 30 days | `up` |
| Queue moves | no job waits over 30 min while the fleet is below `MAX_NODES` | `broker_oldest_queued_job_age_seconds` |
| Idle spend | idle cost under 10% of the bill per week | `GET /reports/cost` (`idle_cost` / `total_cost`) |

Alerts for these are in `deploy/alerts.yml`. Only two page: the broker is down, or a job is
stuck while there is room to run it. Long waits at the node cap are a ticket, because they
are real demand and the answer is a budget decision, not a fix at 3 AM.

Prometheus scrape config the alerts expect:

```yaml
- job_name: gpu-job-broker
  kubernetes_sd_configs: [{role: service}]
  relabel_configs:
    - source_labels: [__meta_kubernetes_service_name]
      regex: gpu-job-broker
      action: keep
```

## Deploy and roll back

- CI (`.github/workflows/ci.yml`) runs lint, tests and a trace replay on Python 3.11 and 3.12,
  then builds the image, starts it and waits for `/readyz`. On `main` it pushes the image to
  GHCR tagged with the commit SHA, only when the repo variable `PUSH_IMAGE` is `true`.
- Release: set the image tag in `deploy/k8s.yaml` and apply. The strategy is `Recreate`
  because only one process may write the database. Expect a few seconds of downtime: clients
  retry submits with the same `Idempotency-Key`, so no job is lost or doubled.
- Roll back: apply the previous image tag. The schema is created with `CREATE TABLE IF NOT
  EXISTS` and has no migrations yet, so an older image reads the same files.

## Start-up

On start the broker loads state from SQLite and reconciles with the provider before
`/readyz` turns green:
1. Nodes the broker meant to launch (saved before the provider call) are matched by client
   token. Found ones are adopted, missing ones are dropped.
2. Provider nodes the broker has no record of are terminated and recorded as `_orphan`, so
   their cost still shows up in the report.
3. Jobs that were running on a node that is gone go back to the queue.

## Backup and restore

- The image has no `sqlite3` tool and its root filesystem is read-only, so back up with
  Python's online backup API into a writable backup volume (safe while the broker runs):
  ```bash
  kubectl exec deploy/gpu-job-broker -- python -c "import sqlite3; \
    sqlite3.connect('/data/broker.db').backup(sqlite3.connect('/backup/broker.db'))"
  ```
  Do the same for `provider.db`. In a real setup this runs as a nightly CronJob.
- Restore: stop the pod, copy the files back, start it. Reconcile then fixes any node that
  started or stopped after the backup was taken.

## Alerts

### Broker down
In wall mode `/readyz` also turns red if the control loop has not ticked for a minute (each
failed tick is logged as `tick failed` with the error), so Kubernetes stops sending traffic.
Check `kubectl logs deploy/gpu-job-broker` and `kubectl describe pod`. A crash at start-up
is usually a bad setting: the broker fails fast on bad `MAX_NODES`, `POLICY` or
`TEAM_WEIGHTS` and says which. A full volume shows as a SQLite write error.

### Queue stuck
1. `GET /nodes` and `GET /queue`. Is the fleet at `MAX_NODES`?
2. At the cap with busy nodes (the `QueueLongAtCap` ticket): this is real demand. Raise
   `MAX_NODES` if the budget allows.
3. Below the cap and nothing booting: look at `broker_breaker_open`. If a breaker is open,
   see the next entry.
4. Logs are JSON lines; search for the job id to see every event for it.

### Provider capacity
A breaker opens after 3 launch failures in a row for a node type and retries after a backoff
(1 to 10 minutes). The broker already falls back to other node types. Nothing to do unless it
lasts: then raise it with the provider and consider pinning a type that has capacity.

### Idle spend
`GET /nodes` shows which nodes are idle. Check `IDLE_TIMEOUT_MIN` (default 10). Idle time
between jobs is billed to the team that owns the node, so `GET /reports/cost` shows who.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `CLOCK_MODE` | `sim` | `wall` for real time, `sim` to move time only with `POST /sim/advance` |
| `MAX_NODES` | 10 | fleet cap, counting booting nodes |
| `IDLE_TIMEOUT_MIN` | 10 | idle minutes before a node is terminated |
| `POLICY` | `fair` | `fair`, `fifo` or `priority` |
| `TEAM_WEIGHTS` | none | e.g. `vision=2,nlp=1`; unlisted teams get 1 |
| `AGING_STEP_MIN` | 30 | waiting this long raises a job one priority level |
| `DATABASE_PATH` | `var/broker.db` | broker state |
| `PROVIDER_DATABASE_PATH` | `var/provider.db` | fake provider state |
| `SIM_SEED`, `SIM_START`, `LOG_LEVEL` | 42, 2025-03-03, INFO | simulation and logging |

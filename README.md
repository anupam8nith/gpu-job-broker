# Shared GPU Job Broker

A small service that takes GPU jobs from teams, places them on rented nodes, starts and stops
nodes to keep the bill down, and reports cost per team. It runs against a fake cloud provider
on a simulated clock, so a full week of traffic replays in a few seconds.

- **Diagrams:** [what was built, at a glance](#at-a-glance)
- **Why I chose this over that:** [Design decisions: why this, not that](#design-decisions-why-this-not-that)
- **Language:** Python 3.11+, FastAPI, SQLite. No other runtime dependencies.
- **Results of the week-long trace:** [docs/REPLAY.md](docs/REPLAY.md)
- **How to run it in production:** [docs/RUNBOOK.md](docs/RUNBOOK.md)
- **Time spent and how it was built:** [TIME_LOG.md](TIME_LOG.md) and the last section below

## At a glance

Three diagrams, one concern each. Sources are the `.dot` files in
[docs/diagrams](docs/diagrams); `make diagrams` redraws them (needs Graphviz).

**1. Architecture:** the parts, what each one owns, and who calls whom.

![Architecture](docs/diagrams/1-architecture.png)

**2. Control loop and scheduling:** the six steps of every tick, how the next job is chosen and
placed, the job and node lifecycles, and what happens on restart.

![Control loop and scheduling](docs/diagrams/2-scheduling.png)

**3. Delivery:** CI, the image, the Kubernetes deployment and the alerts.

![Delivery](docs/diagrams/3-delivery.png)

## Quick start

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
make test                    # 37 tests, about 2 seconds
make replay                  # replays data/01a_trace.csv and prints the tables
make run                     # API on http://localhost:8000, docs at /docs
```

With Docker: `docker compose up --build`.

## API

| Method and path | What it does |
|---|---|
| `POST /jobs` | Submit `{team, gpus, estimated_minutes, priority}`. Send an `Idempotency-Key` header: the same key and body returns the same job (200), the same key with another body is 409. New job is 201. Keys are per team. |
| `GET /jobs/{id}` | One job |
| `POST /jobs/{id}/cancel` | Cancel a queued or running job. Cancelling twice is fine. |
| `POST /jobs/{id}/complete` | Report `{outcome: succeeded \| failed}` for a running job |
| `GET /queue` | Queued jobs in the order they will be considered |
| `GET /nodes?include_ended=false` | Nodes, with free GPUs |
| `GET /reports/cost?from=…&to=…` | GPU-hours and cost per team for a window (ISO 8601 times) |
| `GET /sim/time`, `POST /sim/advance {minutes}` | Read or move the simulated clock |
| `GET /healthz`, `/readyz`, `/metrics` | Liveness, readiness (database up and start-up reconcile done), Prometheus metrics |

In simulation a job ends after its estimate unless you pass `simulated_minutes` (the trace's
`actual_minutes`) or call `/complete`.

## Design decisions: why this, not that

The short version of every choice I made, what I turned down, and what it costs. The numbers
come from the week-long replay ([docs/REPLAY.md](docs/REPLAY.md)). More detail on each is in
[Details behind the decisions](#details-behind-the-decisions).

**1. A node belongs to one team for its whole life, not shared nodes with isolation.**
Security said never share a machine across teams, so I treated it as the one hard rule.
Containers or GPU partitioning on a shared node would still put two teams on one machine.
The cost is real: about 1,091 of the 3,593 week bill is stranded GPUs, mostly small jobs from
quiet teams that each need their own node.

**2. Booting nodes count against the 10-node cap, not only ready ones.**
The provider bills from launch, and a booting node becomes a real node in 4 to 8 minutes, so
counting only ready nodes could put more than 10 billable nodes on the bill. I also hold one
slot for any team with queued work and no node, and free one if the fleet is full.
The cost: during a burst the broker launches less, so the bursting team (vision) waits longer.

**3. Weighted fair share between teams, not FIFO.**
To be honest, the two come out close: total 3,593 vs 3,602, overall p90 wait 64.4 vs 63.6
minutes. The slot rule in point 2 does most of the work. Fair share still protects the small
teams' tails (platform p90 7.3 vs 12.5 minutes), costs nothing extra, and is simple to explain.
The cost is paid by the team that bursts: vision's median wait is 19.6 minutes vs 9.0 under FIFO.

**4. Priority only inside a team, not across teams.**
nlp marks 71% of its jobs as high, so cross-team priority would reward whoever labels the most
jobs high. Priority never stops a running job either, because that wastes paid GPU time. Jobs
gain a level for every 30 minutes they wait, so low jobs are not stuck forever.
The cost: a truly urgent job cannot jump another team's queue.

**5. SQLite in WAL mode, not Postgres or Redis.**
One process, one writer, at most 10 nodes. Every change is one transaction, and launch intent
is written before calling the provider, so a restart loses nothing. No extra database for the
platform team to run or get paged for.
The cost: one replica only, no high availability. If we need two replicas, I would move to
Postgres; the store sits behind one class, so that change stays in one place.

**6. Idle timeout of 10 minutes, not 2 or 30.**
I replayed both. 2 minutes saves 7% (3,343) but waits get worse, because nodes are ended just
before the next job arrives and a new one takes 4 to 8 minutes to boot. 30 minutes costs 8%
more (3,863) and waits also get worse, because idle nodes hold slots other teams need.
The cost: some idle spend remains (163 for the week), billed to the team that owns the node.

**7. A circuit breaker per node type with jittered backoff, not retrying on every tick.**
Capacity errors come in bursts. Retrying every tick would hammer the provider and fill the
logs. The breaker opens after 3 failures in a row and retries after a growing wait of 1 to 10
minutes with jitter, and while one type is out the broker tries other types that fit.
The cost: when a bad spell ends, we can wait up to one backoff before launching again.

**8. Bigger nodes when a team is bursting, not always the right size.**
When a team already has a node booting, or fewer than 3 slots are left, I launch the largest
node. A side run without this rule was 14% cheaper (3,142) but the overall p90 wait more than
doubled (141 vs 64 minutes). I kept the rule, because waits over two hours are not acceptable.
The cost: more stranded GPUs.

**9. A simulated clock that jumps between events, driving the real scheduler.**
The replay calls the same Broker class as the API, so it measures the real code, not a model
of it. The clock jumps to the next event, so a week runs in seconds, and the fake provider is
seeded, so every run gives the same numbers.
The cost: no real network delays or concurrent requests. The wall-clock mode is there for
running it as a real service.

**10. Interruptible nodes designed, not built.**
The design is written below. I did not build it because the trace has no flag saying which
jobs can checkpoint, so I could not measure the savings honestly, and untested code would
weaken the submission.
The cost: the cheaper capacity is left on the table for now.

## How it works

One `Broker` class in `broker/core.py` holds the state in memory and writes every change
through to SQLite in the same transaction. The API and the replay drive that same class, so
the replay measures the real scheduler. Each tick does, in order:

1. Sync nodes with the provider (booting nodes turn ready, failed launches are dropped and
   their jobs go back to the queue).
2. End jobs whose time is up.
3. Schedule queued jobs: pick a team (fairness), place its next job on the fullest node of
   that team that fits (best fit), else wait for a booting node of that team, else launch.
4. Make room: if a team has work but owns no node and the fleet is at the 10-node cap, end an
   idle node now, or mark a node of the team holding the most nodes as draining.
5. Reap nodes idle longer than `IDLE_TIMEOUT_MIN`.

The simulated clock jumps straight to the next event (a job end, a node becoming ready, an
idle deadline), so a week takes seconds.

**Fake provider (`broker/provider.py`).** Its own SQLite file, so its nodes survive a broker
restart and keep billing. Boot takes 4 to 8 minutes; 3% of launches fail after 15 minutes.
`CapacityUnavailable` comes in bursts: each node type has good and bad spells, and in a bad
spell 90% of launches fail. Per-second billing with the 10-minute minimum. Seeded, so runs
repeat exactly.

**When the provider fails.** A circuit breaker per node type opens after 3 failures in a row
and retries after a growing, jittered wait (1 to 10 minutes). While it is open the broker
tries the other node types that fit, and jobs simply wait in the queue. Nothing crashes.

## Details behind the decisions

### How much each voice counts

- **Security** ("never share a machine across teams") is the one hard rule, because a breach
  is not something money or speed makes up for. A node belongs to one team for its whole
  life. This has a cost, measured below.
- **Finance** ("who is accountable for idle?") gets a direct answer: idle time is billed to the
  team that owns the node, and the reaper ends idle nodes after 10 minutes.
- **ML engineers** ("start within 10 minutes") is a target, not a promise. In the trace four of
  five teams have p90 waits under 8 minutes. Vision does not, because of a burst on 5 March
  that needs more than 10 nodes. Meeting it would mean raising the cap, which is a budget
  call, not a scheduler fix.
- **Platform team** ("don't page us weekly") shapes the delivery work: the broker heals itself
  after a restart, it pages only when users are hurt (broker down, a job stuck 30+ minutes),
  and everything else is a ticket. See the runbook.

### Fairness

Two layers:

1. **Every team with work gets a node slot.** While a team has queued jobs and no node, one of
   the 10 slots is kept for it, and if the fleet is full the broker frees one (an idle node at
   once, or by draining a node of the team holding the most). This applies under every policy.
   Without it, one team that grabbed all 10 slots could keep them for as long as it has work.
2. **Order: weighted max-min fair share on GPUs.** The next job comes from the team using the
   fewest GPUs relative to its weight (`TEAM_WEIGHTS`, default 1 each). With a single resource
   this is the same as Dominant Resource Fairness. It is easy to explain and needs no history.

In the trace, layer 1 does most of the work. Layer 2 then trims the tails for small teams
compared with FIFO (platform p90 7.3 vs 12.5 minutes, nlp p99 21.6 vs 33.2, speech p99 37.8
vs 49.9). The price is paid by the team that bursts: vision's median wait is 19.6 minutes
under fair share against 9.0 under FIFO.

### What high priority means

Priority orders jobs **inside a team only**. It never jumps another team and never stops a
running job. Reasons: nlp marks 71% of its jobs as high, so cross-team priority would just
reward whoever labels everything high; and killing running jobs wastes paid GPU time. To stop
low jobs waiting forever, a job gains one priority level for every 30 minutes it waits.

Inside a team the order is strict: if the team's next job cannot start (say an 8-GPU job while
its nodes are part-full and the fleet is at the cap), the team's later jobs wait too, so small
jobs cannot keep taking the GPUs the bigger job needs. This costs a little utilisation and is
what makes the priority order a promise rather than a hint.

### Cost attribution

Every second of every node's bill lands in exactly one bucket, and the buckets add up to the
provider bill:

| Bucket | Meaning | Paid by |
|---|---|---|
| used | GPU-seconds jobs requested | team that ran the jobs |
| stranded | GPUs on a busy node that no job uses | node owner |
| idle | node ready with no jobs | node owner |
| startup | node booting | node owner |
| failed | launches that never became ready | node owner |
| minimum | top-up for nodes that lived under 10 minutes | node owner |

Because nodes are single-team, the owner is always the team that caused the node to exist, so
charging it the idle and stranded time is fair and gives each team a reason to size jobs well.
GPU-hours follow the brief: requested GPUs times hours run.

### Node size

A launch is sized to the team's waiting demand (up to 8 GPUs). Two cases go straight to
gpu-l: the team already has a node booting (it is bursting), or fewer than 3 node slots are
left (slots run out before GPUs do). In a side run without this rule the week cost 3,142
instead of 3,593 (14% less), but the overall p90 wait more than doubled (141 vs 64 minutes;
vision 165 vs 70). I kept the rule: waits over two hours are not acceptable to the ML teams.

### Restart safety

- State lives in SQLite (WAL, `synchronous=FULL`); every change is one transaction.
- Launch intent is written before calling the provider. On start, `reconcile()` adopts nodes
  the provider has under our client token, drops intents that never reached it, terminates
  provider nodes we have no record of (their cost is still reported, as `_orphan`), and
  requeues jobs whose node is gone.
- The simulated clock is saved and resumes where it stopped. Submit keys are stored, so a
  client retry after a crash does not create a second job.

### Interruptible nodes (designed, not built)

They would be opt-in per job (`interruptible: true`) for jobs that checkpoint. On the
2-minute notice the node stops taking jobs; when it is taken back its jobs go back to the
front of their team's queue with their original submit time and `attempts + 1`, and its cost
stays with the owner. A job interrupted twice would go to on-demand nodes. Not built because
the trace has no checkpoint flag, so the savings could not be measured honestly.

## Data problems in the trace

494 rows. What the replay did about each problem:

- 15 rows had non-UTC offsets: converted to UTC.
- 15 rows were out of order: sorted by submit time (stable).
- 14 duplicate rows: dropped by the idempotency key, a hash of the parsed UTC time and the
  other fields. One of them was the same row written with a +01:00 offset.
- 2 rows asked for 3 and 16 GPUs: rejected, since a job can ask for 1, 2, 4 or 8.
- Estimates are rough: actual/estimate has a median of 1.03, p90 of 2.35 and a max of 48.
  The scheduler only sees the estimate, as the brief says.

## Trace replay: short analysis

Full tables in [docs/REPLAY.md](docs/REPLAY.md). Fair share, 10-minute idle timeout:

- **Total cost 3,593** for the week. Used 2,242, stranded 1,091, idle 163, startup 92,
  failed 5. Perfect packing would cost about 2,250, so about 30% of the bill is stranded GPU
  time. Most of that is the price of Security's one-team-per-node rule plus whole-node sizes:
  a 1-GPU job from a quiet team still needs its own node.
- **Waits:** p50 5.8 min, p90 64.4 min overall. Every team except vision has p90 under
  8 minutes. Vision's p90 of 70 minutes comes from the 5 March burst (174 jobs in one hour)
  against the 10-node cap.
- **Compared with FIFO:** almost the same total cost (3,602) and overall p90 (63.6). FIFO
  serves vision's burst faster (median 9.0 vs 19.6 minutes) at the expense of the small
  teams' tails (platform p90 12.5 vs 7.3). Strict cross-team priority comes out almost the
  same as fair share here, because the slot rule and one-team nodes already decide most of it.
  The honest summary: in this trace the structural rules matter more than the ordering policy.
- **Idle timeout:** 2 minutes saves 7% (3,343) but makes waits worse, because nodes are
  ended just before the next job arrives and a new one takes 4 to 8 minutes. 30 minutes costs
  8% more (3,863) and waits get worse too (p90 76 vs 64), probably because idle nodes hold
  slots that other teams need. 10 minutes is a reasonable middle.

## Delivery: package, ship, run

- **Package:** `Dockerfile` (two stages, slim, non-root, health check), `docker-compose.yml`
  with a volume for the database.
- **Ship:** `.github/workflows/ci.yml` lints, tests on Python 3.11 and 3.12, runs the replay
  as a smoke test, builds the image, starts it and waits for `/readyz`. Pushing to GHCR from
  `main` is opt-in: set the repo variable `PUSH_IMAGE` to `true`.
- **Run:** `deploy/k8s.yaml` (one replica, `Recreate`, persistent volume, probes, locked-down
  security context), `deploy/alerts.yml` (two paging alerts, three tickets), JSON logs, and
  [docs/RUNBOOK.md](docs/RUNBOOK.md) with service levels, backup, rollback and what to do for
  each alert.
- **One replica on purpose.** The broker is the single writer of its SQLite file and keeps
  state in memory. That is the right size for 10 nodes. Running more than one would need a
  shared database (Postgres) and leader election; see next steps.

## What I cut and what I'd do next

Cut, in rough order of what I would add first:

1. Interruptible nodes (design above).
2. A booting node is not reserved for a specific job: whichever node is ready first takes
   the next job, so a node launched for a job can end up idle. Usually harmless, sometimes
   costs a node's minimum.
3. A draining node keeps draining even if the starved team found room elsewhere.
4. Circuit breaker state is not saved, so it starts closed after a restart.
5. Wait time after a requeue is measured from submit to the last start.
6. No authentication on the API. In production, put it behind the company's gateway and take
   `team` from the caller's identity instead of the request body.
7. Postgres and leader election if the service ever needs more than one replica.

## Project layout

```
broker/
  core.py      scheduler, reaper, make-room, reconcile (the heart of it)
  models.py    job and node types, allowed state changes
  store.py     SQLite persistence
  provider.py  fake cloud provider
  breaker.py   circuit breaker per node type
  cost.py      cost report and buckets
  replay.py    trace replay and policy comparison
  api.py       HTTP API and metrics
  config.py    settings from environment variables
tests/         37 tests: jobs, scheduling, cost, restart, replay, API, config
deploy/        Kubernetes manifest, alert rules
docs/          runbook, replay results
```

## How this was built, and time spent

AI was used, as the brief allows. The code, tests and docs in this repository were written
by Claude Code (Anthropic's AI coding agent), working from the brief and a design research
pack that I also had prepared with AI. A second AI pass then reviewed the whole repository for
bugs. It found real ones (a freed node slot going back to the wrong team under FIFO, a large
job that could wait forever behind small ones, CI pinned to a Python version the dependencies
no longer support, a background loop that stopped after one error), and each was fixed with a
regression test. I set the direction and asked for the review.

Time, from [TIME_LOG.md](TIME_LOG.md): started 2026-12-13 07:32 UTC, finished 08:24 UTC,
about 52 minutes of AI-assisted wall-clock time. On top of that I spent about 2 hours of my
own time: about 1 h 10 min reading the problem and the research and giving input on the design
decisions, and the rest reviewing. About 2 h 50 min in all.

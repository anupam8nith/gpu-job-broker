"""The Job Broker: accepts jobs, places them on nodes, launches and stops nodes.

One class, one lock. The HTTP API and the trace replay both drive this same
class, so what the tests and the replay measure is what the service does.

A "tick" is one pass of the control loop at the current time:
    1. sync nodes with the provider (booting -> ready, launch failures)
    2. finish jobs whose run time is over
    3. schedule queued jobs (fair share between teams), launching nodes if needed
    4. make room for teams that have work but no node (10-node cap)
    5. reap nodes that have been idle too long
"""

import hashlib
import json
import logging
import math
import re
import threading
from collections import defaultdict

from .breaker import Breaker
from .clock import iso
from .models import (
    BOOTING,
    CANCELLED,
    FAILED,
    FINISHED,
    LAUNCH_FAILED,
    NODE_TYPES,
    PRIORITIES,
    QUEUED,
    READY,
    RUNNING,
    SUCCEEDED,
    TERMINATED,
    VALID_GPUS,
    Job,
    Node,
)
from .provider import CapacityUnavailable

log = logging.getLogger("broker")


def _positive_finite(x) -> bool:
    return isinstance(x, (int, float)) and math.isfinite(x) and x > 0


RETRY_TICK_S = 60  # while work is queued, look again at least every minute
TEAM_NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")


class InvalidJob(ValueError):
    pass


class KeyConflict(Exception):
    """Same idempotency key reused with a different request body."""


class NotFound(KeyError):
    pass


class Broker:
    def __init__(self, settings, store, provider, clock):
        self.s = settings
        self.store = store
        self.provider = provider
        self.clock = clock
        self.breaker = Breaker(seed=settings.seed)
        self.lock = threading.RLock()
        self.jobs: dict[str, Job] = {j.id: j for j in store.load_jobs()}
        self.nodes: dict[str, Node] = {n.id: n for n in store.load_nodes()}
        self.ready_checked = False
        with self.lock:
            self.reconcile()

    # =====================================================================
    # Public API
    # =====================================================================
    def submit(
        self,
        team: str,
        gpus: int,
        estimated_minutes: float,
        priority: str = "normal",
        key: str | None = None,
        run_minutes: float | None = None,
        final_outcome: str = SUCCEEDED,
    ) -> tuple[Job, bool]:
        """Returns (job, created). created is False when the key was seen before."""
        team = (team or "").strip().lower()
        if not TEAM_NAME.fullmatch(team):
            raise InvalidJob("team must be 1-64 chars of a-z, 0-9, '-' or '_'")
        if gpus not in VALID_GPUS:
            raise InvalidJob(f"gpus must be one of {VALID_GPUS}")
        if not _positive_finite(estimated_minutes):
            raise InvalidJob("estimated_minutes must be a positive number")
        if run_minutes is not None and not _positive_finite(run_minutes):
            raise InvalidJob("simulated_minutes must be a positive number")
        if priority not in PRIORITIES:
            raise InvalidJob(f"priority must be one of {list(PRIORITIES)}")

        body = {
            "team": team,
            "gpus": gpus,
            "estimated_minutes": estimated_minutes,
            "priority": priority,
            "run_minutes": run_minutes,
        }
        request_hash = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()

        with self.lock:
            now = self.clock.now()
            if key:
                found = self.store.find_key(team, key)
                if found:
                    if found["request_hash"] != request_hash:
                        raise KeyConflict("idempotency key reused with a different request")
                    return self.jobs[found["job_id"]], False

            n = int(self.store.get_meta("job_counter", "0")) + 1
            job = Job(
                id=f"job-{n:06d}",
                team=team,
                gpus=gpus,
                estimated_minutes=estimated_minutes,
                priority=priority,
                submitted_at=now,
                run_minutes=run_minutes,
                final_outcome=final_outcome,
            )
            with self.store.tx():
                self.store.set_meta("job_counter", str(n))
                self.store.save_job(job)
                if key:
                    self.store.save_key(team, key, request_hash, job.id, now)
                self._event("job_submitted", job=job, gpus=gpus, priority=priority)
            self.jobs[job.id] = job
            self.tick()
            return job, True

    def get(self, job_id: str) -> Job:
        with self.lock:
            if job_id not in self.jobs:
                raise NotFound(job_id)
            return self.jobs[job_id]

    def cancel(self, job_id: str) -> Job:
        """Idempotent: cancelling a finished job returns it unchanged."""
        with self.lock:
            job = self.get(job_id)
            if job.state in FINISHED:
                return job
            self._end_job(job, CANCELLED, self.clock.now())
            self.tick()
            return job

    def complete(self, job_id: str, outcome: str = SUCCEEDED) -> Job:
        """A running job reports that it finished (instead of waiting for the clock)."""
        if outcome not in (SUCCEEDED, FAILED):
            raise InvalidJob("outcome must be succeeded or failed")
        with self.lock:
            job = self.get(job_id)
            if job.state != RUNNING:
                raise InvalidJob(f"job is {job.state}, not running")
            self._end_job(job, outcome, self.clock.now())
            self.tick()
            return job

    def advance_to(self, target: float) -> None:
        """Move simulated time forward, handling every event on the way in order."""
        with self.lock:
            while True:
                nxt = self.next_event_time()
                if nxt is None or nxt > target:
                    break
                self.clock.set(nxt)
                self.tick()
            if target > self.clock.now():
                self.clock.set(target)
            self.tick()

    def queue(self) -> list[Job]:
        """Queued jobs in the order the scheduler would consider them."""
        with self.lock:
            now = self.clock.now()
            usage = self._usage()
            pending = self._pending_by_team(now)
            order = []
            while pending:
                team = self._pick_team(pending, usage)
                job = pending[team].pop(0)
                if not pending[team]:
                    del pending[team]
                usage[team] += job.gpus
                order.append(job)
            return order

    def node_list(self) -> list[Node]:
        with self.lock:
            return list(self.nodes.values())

    def free_gpus(self, node: Node) -> int:
        return node.gpus - sum(j.gpus for j in self._jobs_on(node))

    # =====================================================================
    # The control loop
    # =====================================================================
    def tick(self) -> None:
        with self.lock:
            now = self.clock.now()
            # Save the clock first: everything this tick writes is stamped `now`,
            # so after a crash the clock must not resume earlier than that.
            with self.store.tx():
                self.store.set_meta("clock", repr(now))
            self._sync_nodes(now)
            self._finish_jobs(now)
            starved = self._schedule(now)
            if starved and self._make_room(starved, now):
                self._schedule(now)
            self._reap(now)

    def next_event_time(self) -> float | None:
        """The earliest future moment when a tick could change something."""
        now = self.clock.now()
        times = [j.planned_end() for j in self.jobs.values() if j.state == RUNNING]
        times.append(self.provider.next_event_time())
        for node in self.nodes.values():
            if node.state == READY and not self._jobs_on(node) and node.idle_since is not None:
                times.append(node.idle_since + self.s.idle_timeout_min * 60)
        if any(j.state == QUEUED for j in self.jobs.values()):
            times.append(self.breaker.next_reopen(now))
            times.append(now + RETRY_TICK_S)
        future = [t for t in times if t is not None and t > now]
        return min(future) if future else None

    # --- 1. sync with the provider ----------------------------------------
    def _sync_nodes(self, now: float) -> None:
        for node in list(self.nodes.values()):
            if not node.alive or node.provider_id is None:
                continue
            status = self.provider.status(node.provider_id)
            if node.state == BOOTING and status == "ready":
                node.state = READY
                node.ready_at = self.provider.ready_time(node.provider_id)
                node.idle_since = node.ready_at
                self._save_node(node, "node_ready")
            elif node.state == BOOTING and status == "failed":
                # Never became ready. It is still billing, so terminate it now.
                self.provider.terminate_node(node.provider_id)
                node.state, node.ended_at = LAUNCH_FAILED, now
                self._save_node(node, "node_launch_failed")
            elif status in ("terminated", "missing"):
                # The provider lost it under us. Put its jobs back in the queue.
                for job in self._jobs_on(node):
                    self._requeue(job, now)
                node.state, node.ended_at = TERMINATED, now
                self._save_node(node, "node_lost", provider_status=status)

    # --- 2. finish jobs -----------------------------------------------------
    def _finish_jobs(self, now: float) -> None:
        for job in list(self.jobs.values()):
            if job.state == RUNNING and job.planned_end() <= now:
                self._end_job(job, job.final_outcome, job.planned_end())

    # --- 3. schedule ----------------------------------------------------------
    def _schedule(self, now: float) -> set[str]:
        """Place queued jobs. Returns teams that have work but no node and no free slot."""
        alive = [n for n in self.nodes.values() if n.alive]
        free = {n.id: self.free_gpus(n) for n in alive if not n.draining}
        usage = self._usage()
        pending = self._pending_by_team(now)
        starved: set[str] = set()
        # Teams with work but no node. Keep one slot free for each of them, so a
        # team that already has nodes cannot take the last slots (any policy).
        nodeless = {t for t in pending if not any(n.team == t for n in alive)}

        while pending:
            team = self._pick_team(pending, usage)
            job = pending[team].pop(0)
            if not pending[team]:
                del pending[team]

            # a) a ready node of this team with room: start now
            node = self._best_fit(job, [n for n in alive if n.state == READY], free)
            if node:
                self._start_job(job, node, now)
                free[node.id] -= job.gpus
                usage[team] += job.gpus
                continue
            # b) a booting node of this team will have room: wait for it
            node = self._best_fit(job, [n for n in alive if n.state == BOOTING], free)
            if node:
                free[node.id] -= job.gpus
                usage[team] += job.gpus
                continue
            # c) launch a node, if under the cap and the provider cooperates
            at_cap = len(alive) + len(nodeless - {team}) >= self.s.max_nodes
            if not at_cap:
                demand = job.gpus + sum(j.gpus for j in pending.get(team, []))
                node = self._launch(team, job.gpus, demand, len(alive), now)
                if node:
                    alive.append(node)
                    nodeless.discard(team)
                    free[node.id] = node.gpus - job.gpus
                    usage[team] += job.gpus
                    continue
            # d) this job cannot start. Its team's later jobs wait too, so small
            # jobs cannot keep filling the GPUs a bigger, earlier job needs.
            pending.pop(team, None)
            if at_cap and team in nodeless:
                starved.add(team)
        return starved

    def _pending_by_team(self, now: float) -> dict[str, list[Job]]:
        pending: dict[str, list[Job]] = defaultdict(list)
        for job in self.jobs.values():
            if job.state == QUEUED:
                pending[job.team].append(job)
        for jobs in pending.values():
            jobs.sort(key=lambda j: self._job_key(j, now))
        return dict(pending)

    def _job_key(self, job: Job, now: float):
        """Order of jobs. Smaller sorts first."""
        if self.s.policy == "fifo":
            return (job.submitted_at, job.id)
        if self.s.policy == "priority":  # strict priority across all teams, no aging
            return (-PRIORITIES[job.priority], job.submitted_at, job.id)
        # fair: priority with aging, inside the team
        return (-self._effective_priority(job, now), job.submitted_at, job.id)

    def _effective_priority(self, job: Job, now: float) -> int:
        """Aging: every AGING_STEP_MIN of waiting lifts a job one level, up to high."""
        waited_steps = int((now - job.submitted_at) / (self.s.aging_step_min * 60))
        return min(PRIORITIES[job.priority] + waited_steps, PRIORITIES["high"])

    def _pick_team(self, pending: dict[str, list[Job]], usage: dict[str, float]) -> str:
        """Which team goes next.

        fair: the team using the fewest GPUs relative to its weight (max-min fair
        share; with one resource this is the same as DRF). Ties: oldest head job.
        fifo / priority: the team whose head job sorts first globally.
        """
        now = self.clock.now()
        if self.s.policy == "fair":
            return min(
                pending,
                key=lambda t: (
                    usage[t] / self.s.team_weights.get(t, 1.0),
                    pending[t][0].submitted_at,
                ),
            )
        return min(pending, key=lambda t: self._job_key(pending[t][0], now))

    @staticmethod
    def _best_fit(job: Job, nodes: list[Node], free: dict[str, int]) -> Node | None:
        """The fullest node of the job's team that still fits it (bin packing).
        Packing tightly leaves other nodes empty so the reaper can remove them."""
        fits = [n for n in nodes if n.team == job.team and free.get(n.id, 0) >= job.gpus]
        return min(fits, key=lambda n: (free[n.id], n.id)) if fits else None

    # --- launching ----------------------------------------------------------
    def _choose_types(self, team: str, job_gpus: int, demand: int, alive_count: int) -> list[str]:
        """Node types to try, best first.

        Size the node to the team's waiting demand (up to 8 GPUs), not just to
        this job. Two cases get the biggest node:
          - the team already has a node booting: its demand is outgrowing what
            is on the way, so it is bursting (jobs arrive one by one, so the
            queue alone underestimates a burst);
          - node slots are scarce: the 10-node cap runs out before GPUs do.
        Later entries are fallbacks used while a type's circuit breaker is open.
        """
        want = max(job_gpus, min(demand, 8))
        team_booting = any(n.team == team and n.state == BOOTING for n in self.nodes.values())
        if team_booting or alive_count >= self.s.max_nodes - 3:
            want = 8
        fitting = [t for t, (g, _) in NODE_TYPES.items() if g >= job_gpus]

        # Types at least as big as wanted come first, closest size first.
        def rank(t):
            gpus = NODE_TYPES[t][0]
            return (gpus < want, abs(gpus - want))

        return sorted(fitting, key=rank)

    def _launch(self, team: str, job_gpus: int, demand: int, alive_count: int, now: float):
        for node_type in self._choose_types(team, job_gpus, demand, alive_count):
            if not self.breaker.allows(node_type, now):
                continue
            n = int(self.store.get_meta("node_counter", "0")) + 1
            node = Node(id=f"node-{n:05d}", team=team, type=node_type, launched_at=now)
            # Write-ahead: record the intent BEFORE calling the provider, so a
            # crash between the call and the save can be repaired on restart.
            with self.store.tx():
                self.store.set_meta("node_counter", str(n))
                self.store.save_node(node)
            try:
                node.provider_id = self.provider.launch_node(node_type, client_token=node.id)
            except CapacityUnavailable:
                self.breaker.record_failure(node_type, now)
                with self.store.tx():
                    self.store.delete_node(node.id)
                    self._event(
                        "launch_capacity_unavailable",
                        team=team,
                        node_type=node_type,
                        breaker=self.breaker.state(node_type, now),
                    )
                continue
            self.breaker.record_success(node_type)
            self.nodes[node.id] = node
            self._save_node(node, "node_launched", node_type=node_type)
            return node
        return None

    # --- 4. make room under the node cap -----------------------------------
    def _make_room(self, starved: set[str], now: float) -> bool:
        """A team with queued work and no node at all gets a slot.

        Without this, team isolation plus the cap lets one team that grabbed
        every slot keep them for as long as it has work. Order of preference:
        1) terminate an idle node now (don't wait for the idle timeout);
        2) otherwise mark one node of the team holding the most nodes as
           draining: it takes no new jobs and is terminated when empty.
        Running jobs are never killed. Returns True if a slot was freed now.
        """
        freed = False
        idle = sorted(
            (
                n
                for n in self.nodes.values()
                if n.state == READY and n.team not in starved and not self._jobs_on(n)
            ),
            key=lambda n: n.idle_since or 0,
        )
        for team in sorted(starved):
            if idle:
                node = idle.pop(0)
                self._terminate(node, now, reason=f"slot_for_{team}")
                freed = True
                continue
            if sum(1 for n in self.nodes.values() if n.alive and n.draining) >= len(starved):
                continue
            victim = self._drain_victim(now)
            if victim:
                victim.draining = True
                self._save_node(victim, "node_draining", for_team=team)
        return freed

    def _drain_victim(self, now: float) -> Node | None:
        counts: dict[str, int] = defaultdict(int)
        for n in self.nodes.values():
            if n.alive and not n.draining:
                counts[n.team] += 1
        usage = self._usage()
        teams = [t for t, c in counts.items() if c >= 2]  # never take a team's last node
        if not teams:
            return None
        team = max(teams, key=lambda t: (counts[t], usage[t] / self.s.team_weights.get(t, 1.0)))
        candidates = [
            n for n in self.nodes.values() if n.team == team and n.state == READY and not n.draining
        ]
        if not candidates:
            return None

        def expected_free_at(node: Node) -> float:  # by estimates, which are often wrong
            ends = [j.started_at + j.estimated_minutes * 60 for j in self._jobs_on(node)]
            return max(ends, default=now)

        return min(candidates, key=expected_free_at)

    # --- 5. idle reaper -------------------------------------------------------
    def _reap(self, now: float) -> None:
        timeout = self.s.idle_timeout_min * 60
        for node in list(self.nodes.values()):
            if node.state != READY or self._jobs_on(node):
                continue
            if node.draining:
                self._terminate(node, now, reason="drained")
            elif node.idle_since is not None and now - node.idle_since >= timeout:
                self._terminate(node, now, reason="idle_timeout")

    # =====================================================================
    # Restart safety
    # =====================================================================
    def reconcile(self) -> None:
        """Compare what we think exists with what the provider says, and fix it.
        Runs on start-up (the Kubernetes controller pattern)."""
        now = self.clock.now()
        provider_nodes = self.provider.list_nodes()
        by_token = {p["client_token"]: p for p in provider_nodes}
        for node in list(self.nodes.values()):
            if not node.alive:
                continue
            if node.provider_id is None:  # crashed between intent and launch result
                found = by_token.get(node.id)
                if found:
                    node.provider_id, node.launched_at = found["id"], found["launched_at"]
                    self._save_node(node, "node_adopted")
                else:
                    with self.store.tx():
                        self.store.delete_node(node.id)
                    del self.nodes[node.id]
        known = {n.provider_id for n in self.nodes.values()}
        for p in provider_nodes:
            if p["id"] not in known and p["status"] != "terminated":
                # A node we have no record of: stop paying for it, keep it on the books.
                self.provider.terminate_node(p["id"])
                orphan = Node(
                    id=f"orphan-{p['id']}",
                    team="_orphan",
                    type=p["type"],
                    state=TERMINATED,
                    provider_id=p["id"],
                    launched_at=p["launched_at"],
                    ended_at=now,
                )
                self.nodes[orphan.id] = orphan
                self._save_node(orphan, "orphan_terminated")
        self.tick()  # syncs node states, requeues jobs on lost nodes
        self.ready_checked = True

    # =====================================================================
    # Helpers that change state (each one writes through to SQLite)
    # =====================================================================
    def _start_job(self, job: Job, node: Node, now: float) -> None:
        job.move_to(RUNNING)
        job.started_at, job.node_id = now, node.id
        job.attempts += 1
        node.idle_since = None
        with self.store.tx():
            self.store.save_job(job)
            self.store.save_node(node)
            self.store.start_run(job)
            self._event("job_started", job=job, node=node, wait_s=round(now - job.submitted_at))

    def _end_job(self, job: Job, state: str, at: float) -> None:
        was_running = job.state == RUNNING
        node = self.nodes.get(job.node_id) if was_running else None
        job.move_to(state)
        job.ended_at = at
        with self.store.tx():
            if was_running:
                self.store.end_run(job, at)
            self.store.save_job(job)
            if node and not self._jobs_on(node):
                node.idle_since = at
                self.store.save_node(node)
            self._event(f"job_{state}", job=job, node=node)

    def _requeue(self, job: Job, now: float) -> None:
        with self.store.tx():
            self.store.end_run(job, now)
            job.move_to(QUEUED)
            job.node_id = None
            self.store.save_job(job)
            self._event("job_requeued", job=job)

    def _terminate(self, node: Node, now: float, reason: str) -> None:
        self.provider.terminate_node(node.provider_id)
        node.state, node.ended_at = TERMINATED, now
        self._save_node(node, "node_terminated", reason=reason)

    def _save_node(self, node: Node, event: str, **detail) -> None:
        with self.store.tx():
            self.store.save_node(node)
            self._event(event, node=node, **detail)

    def _event(
        self,
        kind: str,
        job: Job | None = None,
        node: Node | None = None,
        team: str | None = None,
        **detail,
    ) -> None:
        team = team or (job.team if job else node.team if node else None)
        at = self.clock.now()
        self.store.event(
            at, kind, job.id if job else None, node.id if node else None, team, **detail
        )
        log.info(
            json.dumps(
                {
                    "sim_time": iso(at),
                    "event": kind,
                    "team": team,
                    "job_id": job.id if job else None,
                    "node_id": node.id if node else None,
                    **detail,
                }
            )
        )

    # --- read-only helpers --------------------------------------------------
    def _jobs_on(self, node: Node) -> list[Job]:
        return [j for j in self.jobs.values() if j.state == RUNNING and j.node_id == node.id]

    def _usage(self) -> dict[str, float]:
        usage: dict[str, float] = defaultdict(float)
        for j in self.jobs.values():
            if j.state == RUNNING:
                usage[j.team] += j.gpus
        return usage

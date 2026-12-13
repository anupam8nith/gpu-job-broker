"""Plain data objects and the rules for how their state may change."""

from dataclasses import dataclass

# --- Provider facts from the brief -------------------------------------------
NODE_TYPES = {  # type: (gpus, price per hour)
    "gpu-s": (1, 1.00),
    "gpu-m": (4, 4.50),
    "gpu-l": (8, 8.50),
}
VALID_GPUS = (1, 2, 4, 8)
PRIORITIES = {"low": 0, "normal": 1, "high": 2}

# --- Job lifecycle -----------------------------------------------------------
QUEUED, RUNNING, SUCCEEDED, FAILED, CANCELLED = (
    "queued",
    "running",
    "succeeded",
    "failed",
    "cancelled",
)
FINISHED = (SUCCEEDED, FAILED, CANCELLED)
ALLOWED = {
    QUEUED: {RUNNING, CANCELLED},
    RUNNING: {SUCCEEDED, FAILED, CANCELLED, QUEUED},  # QUEUED = node lost, retry
    SUCCEEDED: set(),
    FAILED: set(),
    CANCELLED: set(),
}

# --- Node lifecycle ----------------------------------------------------------
BOOTING, READY, TERMINATED, LAUNCH_FAILED = "booting", "ready", "terminated", "launch_failed"


class IllegalTransition(Exception):
    pass


@dataclass
class Job:
    id: str
    team: str
    gpus: int
    estimated_minutes: float
    priority: str
    submitted_at: float
    state: str = QUEUED
    started_at: float | None = None
    ended_at: float | None = None
    node_id: str | None = None
    attempts: int = 0
    # Simulation only: how long the job really runs and how it ends.
    # Defaults: runs for its estimate and succeeds. The trace replay sets them.
    run_minutes: float | None = None
    final_outcome: str = SUCCEEDED

    def move_to(self, new_state: str) -> None:
        if new_state not in ALLOWED[self.state]:
            raise IllegalTransition(f"job {self.id}: {self.state} -> {new_state}")
        self.state = new_state

    def planned_end(self) -> float:
        assert self.started_at is not None
        minutes = self.run_minutes if self.run_minutes is not None else self.estimated_minutes
        return self.started_at + minutes * 60


@dataclass
class Node:
    id: str  # our id, also passed to the provider as a client token
    team: str  # Security rule: a node serves exactly one team for its whole life
    type: str
    state: str = BOOTING
    provider_id: str | None = None
    launched_at: float | None = None
    ready_at: float | None = None
    ended_at: float | None = None
    idle_since: float | None = None
    draining: bool = False  # no new jobs; terminate as soon as it is empty

    @property
    def gpus(self) -> int:
        return NODE_TYPES[self.type][0]

    @property
    def price_per_hour(self) -> float:
        return NODE_TYPES[self.type][1]

    @property
    def alive(self) -> bool:
        return self.state in (BOOTING, READY)

"""Settings, read once from environment variables (12-factor style).

Every knob has a safe default so `python -m broker...` works with no setup.
Bad values fail fast at start-up instead of misbehaving later.
"""

import logging
import math
import os
from dataclasses import dataclass, field


def _team_weights(raw: str) -> dict[str, float]:
    # Format: "vision=1,speech=2". Teams not listed get weight 1.
    weights: dict[str, float] = {}
    for part in filter(None, (p.strip() for p in raw.split(","))):
        name, _, value = part.partition("=")
        weights[name.strip().lower()] = float(value)  # team names are lower case
    return weights


@dataclass
class Settings:
    db_path: str = "var/broker.db"
    provider_db_path: str = "var/provider.db"
    max_nodes: int = 10
    idle_timeout_min: float = 10.0
    policy: str = "fair"  # fair | fifo | priority
    aging_step_min: float = 30.0  # waiting this long raises a job one priority level
    team_weights: dict[str, float] = field(default_factory=dict)
    seed: int = 42
    clock_mode: str = "sim"  # sim: clock moves only via /sim/advance; wall: real time
    sim_start: str = "2025-03-03T00:00:00+00:00"
    log_level: str = "INFO"

    def validate(self) -> "Settings":
        if self.max_nodes < 1:
            raise ValueError("MAX_NODES must be at least 1")
        if self.idle_timeout_min < 0:
            raise ValueError("IDLE_TIMEOUT_MIN must be 0 or more")
        if self.policy not in ("fair", "fifo", "priority"):
            raise ValueError("POLICY must be fair, fifo or priority")
        if self.clock_mode not in ("sim", "wall"):
            raise ValueError("CLOCK_MODE must be sim or wall")
        if self.aging_step_min <= 0:
            raise ValueError("AGING_STEP_MIN must be more than 0")
        if not all(math.isfinite(w) and w > 0 for w in self.team_weights.values()):
            raise ValueError("TEAM_WEIGHTS must all be positive numbers")
        self.log_level = self.log_level.upper()
        if not isinstance(logging.getLevelName(self.log_level), int):
            raise ValueError("LOG_LEVEL must be DEBUG, INFO, WARNING or ERROR")
        return self


def load_settings() -> Settings:
    env = os.environ
    return Settings(
        db_path=env.get("DATABASE_PATH", "var/broker.db"),
        provider_db_path=env.get("PROVIDER_DATABASE_PATH", "var/provider.db"),
        max_nodes=int(env.get("MAX_NODES", "10")),
        idle_timeout_min=float(env.get("IDLE_TIMEOUT_MIN", "10")),
        policy=env.get("POLICY", "fair"),
        aging_step_min=float(env.get("AGING_STEP_MIN", "30")),
        team_weights=_team_weights(env.get("TEAM_WEIGHTS", "")),
        seed=int(env.get("SIM_SEED", "42")),
        clock_mode=env.get("CLOCK_MODE", "sim"),
        sim_start=env.get("SIM_START", "2025-03-03T00:00:00+00:00"),
        log_level=env.get("LOG_LEVEL", "INFO"),
    ).validate()

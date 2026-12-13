"""Circuit breaker, one per node type.

Why: CapacityUnavailable comes in bursts. Hammering the provider during a burst
wastes calls and can make things worse. After 3 failures in a row the breaker
"opens" and we stop asking for that node type for a cooldown, then let one
trial launch through ("half-open"). Success closes it; failure reopens it with
a doubled cooldown, capped at 10 minutes. Jitter stops all types retrying at
the same instant.
"""

import random
from collections import defaultdict

THRESHOLD = 3
BASE_COOLDOWN_S = 60
MAX_COOLDOWN_S = 600


class Breaker:
    def __init__(self, seed: int = 0):
        self.failures: dict[str, int] = defaultdict(int)  # failures in a row
        self.trips: dict[str, int] = defaultdict(int)  # times opened in a row
        self.open_until: dict[str, float] = {}
        self._rng = random.Random(seed)

    def allows(self, node_type: str, now: float) -> bool:
        return now >= self.open_until.get(node_type, 0.0)

    def record_success(self, node_type: str) -> None:
        self.failures[node_type] = 0
        self.trips[node_type] = 0

    def record_failure(self, node_type: str, now: float) -> None:
        self.failures[node_type] += 1
        half_open_failed = self.trips[node_type] > 0
        if self.failures[node_type] >= THRESHOLD or half_open_failed:
            cooldown = min(BASE_COOLDOWN_S * 2 ** self.trips[node_type], MAX_COOLDOWN_S)
            # "Equal jitter": wait between half and all of the cooldown.
            self.open_until[node_type] = now + cooldown / 2 + self._rng.uniform(0, cooldown / 2)
            self.trips[node_type] += 1
            self.failures[node_type] = 0

    def state(self, node_type: str, now: float) -> str:
        if not self.allows(node_type, now):
            return "open"
        return "half_open" if self.trips[node_type] > 0 else "closed"

    def next_reopen(self, now: float) -> float | None:
        future = [t for t in self.open_until.values() if t > now]
        return min(future) if future else None

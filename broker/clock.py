"""Clocks. Time everywhere is float seconds since the Unix epoch (UTC).

The broker never calls time.time() directly: it asks a Clock. Tests and the
trace replay use SimClock, which only moves when told to, so a simulated week
runs in seconds. Production would use WallClock.
"""

import time
from datetime import datetime, timezone


class SimClock:
    def __init__(self, start: float):
        self._now = start

    def now(self) -> float:
        return self._now

    def set(self, t: float) -> None:
        if t < self._now:
            raise ValueError("simulated time cannot go backwards")
        self._now = t


class WallClock:
    def now(self) -> float:
        return time.time()

    def set(self, t: float) -> None:  # pragma: no cover - not used in wall mode
        raise RuntimeError("cannot set the wall clock")


def parse_ts(value: str) -> float:
    """ISO 8601 text to epoch seconds. Offsets like +01:00 are honoured."""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)  # assumption: no offset means UTC
    return dt.timestamp()


def iso(t: float | None) -> str | None:
    if t is None:
        return None
    return datetime.fromtimestamp(t, tz=timezone.utc).isoformat().replace("+00:00", "Z")

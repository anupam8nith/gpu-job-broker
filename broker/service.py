"""Wires the pieces together. Used by the HTTP app, the replay and the tests."""

from .clock import SimClock, WallClock, parse_ts
from .core import Broker
from .cost import cost_report
from .provider import FakeProvider
from .store import Store


def build_broker(settings, db_path: str | None = None, provider_db_path: str | None = None):
    store = Store(db_path or settings.db_path)
    if settings.clock_mode == "wall":
        clock = WallClock()
    else:
        # After a restart, simulated time resumes where it stopped.
        saved = store.get_meta("clock")
        clock = SimClock(float(saved) if saved else parse_ts(settings.sim_start))
    provider = FakeProvider(provider_db_path or settings.provider_db_path, clock, settings.seed)
    return Broker(settings, store, provider, clock)


def report(broker: Broker, start: float, end: float) -> dict:
    with broker.lock:
        return cost_report(broker.node_list(), broker.store.runs(), start, end, broker.clock.now())

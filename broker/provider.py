"""A fake cloud provider. It stands in for a real API and keeps its own state
in its own SQLite file, so nodes stay alive and billing across a broker restart
(the brief requires that).

Behaviour from the brief, plus my assumptions (marked):
- A node is ready 4 to 8 minutes after launch (uniform; assumption).
- About 3% of launches never become ready; the provider reports failure after
  15 minutes. Billing continues until terminate_node is called (assumption).
- CapacityUnavailable comes in bursts. Model (assumption): each node type is in
  a "good" or "bad" period. Good: 2% of launches fail, and 5% of calls start a
  bad period lasting 10 to 30 minutes. Bad: 90% of launches fail.
- Billing is per second from launch to terminate, with a 10-minute minimum.

Randomness is seeded and keyed by a persisted call counter, so a run is
reproducible and stays reproducible across restarts.
"""

import os
import random
import sqlite3

from .models import NODE_TYPES

BOOT_MIN_S, BOOT_MAX_S = 4 * 60, 8 * 60
NEVER_READY_P = 0.03
REPORT_FAILURE_AFTER_S = 15 * 60
MIN_BILL_S = 10 * 60
GOOD_FAIL_P, BAD_FAIL_P, BAD_START_P = 0.02, 0.90, 0.05
BAD_MIN_S, BAD_MAX_S = 10 * 60, 30 * 60


class CapacityUnavailable(Exception):
    pass


class FakeProvider:
    def __init__(self, path: str, clock, seed: int = 42):
        self.clock = clock
        self.seed = seed
        if path != ":memory:":
            os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS nodes (
                id TEXT PRIMARY KEY, client_token TEXT, type TEXT, launched_at REAL,
                ready_at REAL, fails_at REAL, terminated_at REAL
            );
            CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
            """
        )

    # --- the provider API the broker uses -----------------------------------
    def launch_node(self, node_type: str, client_token: str) -> str:
        now = self.clock.now()
        rng = self._next_rng()
        bad_until = float(self._meta(f"bad_until:{node_type}", "0"))
        if now < bad_until:
            if rng.random() < BAD_FAIL_P:
                raise CapacityUnavailable(node_type)
        elif rng.random() < BAD_START_P:
            self._set_meta(f"bad_until:{node_type}", str(now + rng.uniform(BAD_MIN_S, BAD_MAX_S)))
            raise CapacityUnavailable(node_type)
        elif rng.random() < GOOD_FAIL_P:
            raise CapacityUnavailable(node_type)

        if rng.random() < NEVER_READY_P:
            ready_at, fails_at = None, now + REPORT_FAILURE_AFTER_S
        else:
            ready_at, fails_at = now + rng.uniform(BOOT_MIN_S, BOOT_MAX_S), None
        node_id = f"i-{int(self._meta('launches', '0')):05d}"
        self.db.execute(
            "INSERT INTO nodes VALUES (?, ?, ?, ?, ?, ?, NULL)",
            (node_id, client_token, node_type, now, ready_at, fails_at),
        )
        return node_id

    def terminate_node(self, node_id: str) -> None:
        self.db.execute(
            "UPDATE nodes SET terminated_at = ? WHERE id = ? AND terminated_at IS NULL",
            (self.clock.now(), node_id),
        )

    def status(self, node_id: str) -> str:
        """booting | ready | failed | terminated, as of now. 'missing' if unknown."""
        row = self.db.execute("SELECT * FROM nodes WHERE id = ?", (node_id,)).fetchone()
        if row is None:
            return "missing"
        return self._status(row, self.clock.now())

    def ready_time(self, node_id: str) -> float | None:
        row = self.db.execute("SELECT ready_at FROM nodes WHERE id = ?", (node_id,)).fetchone()
        return row["ready_at"] if row else None

    def list_nodes(self) -> list[dict]:
        now = self.clock.now()
        return [
            {**dict(r), "status": self._status(r, now)}
            for r in self.db.execute("SELECT * FROM nodes")
        ]

    # --- billing ------------------------------------------------------------
    def bill(self, until: float | None = None) -> float:
        """Total charge so far. The 10-minute minimum applies once a node is terminated."""
        until = self.clock.now() if until is None else until
        total = 0.0
        for r in self.db.execute("SELECT * FROM nodes"):
            end = r["terminated_at"] if r["terminated_at"] is not None else until
            seconds = end - r["launched_at"]
            if r["terminated_at"] is not None:
                seconds = max(seconds, MIN_BILL_S)
            total += seconds * NODE_TYPES[r["type"]][1] / 3600
        return total

    # --- simulation hook ----------------------------------------------------
    def next_event_time(self) -> float | None:
        """When the next booting node becomes ready or reports failure."""
        now = self.clock.now()
        row = self.db.execute(
            "SELECT MIN(COALESCE(ready_at, fails_at)) AS t FROM nodes "
            "WHERE terminated_at IS NULL AND COALESCE(ready_at, fails_at) > ?",
            (now,),
        ).fetchone()
        return row["t"]

    # --- internals ----------------------------------------------------------
    @staticmethod
    def _status(row, now: float) -> str:
        if row["terminated_at"] is not None:
            return "terminated"
        if row["ready_at"] is not None and now >= row["ready_at"]:
            return "ready"
        if row["fails_at"] is not None and now >= row["fails_at"]:
            return "failed"
        return "booting"

    def _next_rng(self) -> random.Random:
        n = int(self._meta("launches", "0")) + 1
        self._set_meta("launches", str(n))
        return random.Random(f"{self.seed}:{n}")

    def _meta(self, key: str, default: str) -> str:
        row = self.db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row["value"] if row else default

    def _set_meta(self, key: str, value: str) -> None:
        self.db.execute("INSERT OR REPLACE INTO meta VALUES (?, ?)", (key, value))

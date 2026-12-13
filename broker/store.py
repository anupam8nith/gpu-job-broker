"""SQLite persistence for the broker.

Design: the Broker keeps jobs and nodes in memory for speed, and writes every
change through to SQLite in the same transaction as an event row. On restart
the Broker reloads from here. SQLite runs in WAL mode so readers (reports)
never block the writer.

Pass ":memory:" as the path for tests and the trace replay.
"""

import json
import os
import sqlite3
from contextlib import contextmanager
from dataclasses import asdict, fields

from .models import Job, Node

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, team TEXT, gpus INTEGER, estimated_minutes REAL,
    priority TEXT, submitted_at REAL, state TEXT, started_at REAL, ended_at REAL,
    node_id TEXT, attempts INTEGER, run_minutes REAL, final_outcome TEXT
);
CREATE TABLE IF NOT EXISTS nodes (
    id TEXT PRIMARY KEY, team TEXT, type TEXT, state TEXT, provider_id TEXT,
    launched_at REAL, ready_at REAL, ended_at REAL, idle_since REAL, draining INTEGER
);
-- One row per job run on a node. The cost report is built from these.
CREATE TABLE IF NOT EXISTS runs (
    job_id TEXT, attempt INTEGER, node_id TEXT, team TEXT, gpus INTEGER,
    started_at REAL, ended_at REAL, PRIMARY KEY (job_id, attempt)
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, at REAL, kind TEXT,
    job_id TEXT, node_id TEXT, team TEXT, detail TEXT
);
CREATE TABLE IF NOT EXISTS idempotency_keys (
    team TEXT, key TEXT, request_hash TEXT, job_id TEXT, created_at REAL,
    PRIMARY KEY (team, key)
);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
"""


class Store:
    def __init__(self, path: str):
        if path != ":memory:":
            os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        # check_same_thread=False: FastAPI runs handlers in a thread pool.
        # The Broker's lock makes sure only one thread uses this at a time.
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(SCHEMA)

    @contextmanager
    def tx(self):
        """All writes inside one `with store.tx():` commit together or not at all."""
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        self.db.execute("COMMIT")

    # --- jobs and nodes -----------------------------------------------------
    def save_job(self, job: Job) -> None:
        self._upsert("jobs", asdict(job))

    def save_node(self, node: Node) -> None:
        row = asdict(node)
        row["draining"] = int(node.draining)
        self._upsert("nodes", row)

    def load_jobs(self) -> list[Job]:
        names = [f.name for f in fields(Job)]
        return [Job(**{n: r[n] for n in names}) for r in self.db.execute("SELECT * FROM jobs")]

    def load_nodes(self) -> list[Node]:
        names = [f.name for f in fields(Node)]
        nodes = []
        for r in self.db.execute("SELECT * FROM nodes"):
            values = {n: r[n] for n in names}
            values["draining"] = bool(values["draining"])
            nodes.append(Node(**values))
        return nodes

    def _upsert(self, table: str, row: dict) -> None:
        cols = ", ".join(row)
        marks = ", ".join("?" for _ in row)
        sql = f"INSERT OR REPLACE INTO {table} ({cols}) VALUES ({marks})"
        self.db.execute(sql, list(row.values()))

    # --- job runs (for the cost report) -------------------------------------
    def start_run(self, job: Job) -> None:
        self.db.execute(
            "INSERT INTO runs VALUES (?, ?, ?, ?, ?, ?, NULL)",
            (job.id, job.attempts, job.node_id, job.team, job.gpus, job.started_at),
        )

    def end_run(self, job: Job, at: float) -> None:
        self.db.execute(
            "UPDATE runs SET ended_at = ? WHERE job_id = ? AND attempt = ?",
            (at, job.id, job.attempts),
        )

    def runs(self) -> list[sqlite3.Row]:
        return list(self.db.execute("SELECT * FROM runs"))

    # --- events (append-only audit log) -------------------------------------
    def event(self, at: float, kind: str, job_id=None, node_id=None, team=None, **detail) -> None:
        self.db.execute(
            "INSERT INTO events (at, kind, job_id, node_id, team, detail) VALUES (?,?,?,?,?,?)",
            (at, kind, job_id, node_id, team, json.dumps(detail) if detail else None),
        )

    # --- idempotency keys ---------------------------------------------------
    def find_key(self, team: str, key: str):
        return self.db.execute(
            "SELECT request_hash, job_id FROM idempotency_keys WHERE team = ? AND key = ?",
            (team, key),
        ).fetchone()

    def save_key(self, team: str, key: str, request_hash: str, job_id: str, at: float) -> None:
        self.db.execute(
            "INSERT INTO idempotency_keys VALUES (?, ?, ?, ?, ?)",
            (team, key, request_hash, job_id, at),
        )

    # --- small key/value settings (simulated clock, id counters) ------------
    def get_meta(self, key: str, default: str | None = None) -> str | None:
        row = self.db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row["value"] if row else default

    def set_meta(self, key: str, value: str) -> None:
        self.db.execute("INSERT OR REPLACE INTO meta VALUES (?, ?)", (key, value))

    def delete_node(self, node_id: str) -> None:
        self.db.execute("DELETE FROM nodes WHERE id = ?", (node_id,))

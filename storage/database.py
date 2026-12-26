"""SQLite persistence for tasks, leases, events and the monotonic fencing
counter. Synchronous sqlite3 guarded by a lock — throughput is tiny (a handful
of control messages), so an async driver would be over-engineering.

All state needed to recover after a restart lives here.
"""
from __future__ import annotations

import json
import sqlite3
import threading
from typing import Optional

from storage.models import Task, TaskStatus

_SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    task_id            TEXT PRIMARY KEY,
    description        TEXT NOT NULL,
    role_id            TEXT NOT NULL DEFAULT '',
    status             TEXT NOT NULL,
    current_agent_id   TEXT,
    attempt_id         INTEGER NOT NULL DEFAULT 0,
    fencing_token      INTEGER NOT NULL DEFAULT 0,
    lease_id           TEXT,
    exhausted_agent_ids TEXT NOT NULL DEFAULT '[]',
    last_activity      REAL NOT NULL DEFAULT 0,
    updated_at         TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS leases (
    lease_id       TEXT PRIMARY KEY,
    task_id        TEXT NOT NULL,
    agent_id       TEXT NOT NULL,
    fencing_token  INTEGER NOT NULL,
    attempt_id     INTEGER NOT NULL,
    expires_at     REAL NOT NULL,
    revoked        INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS events (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id    TEXT,
    agent_id   TEXT,
    pubkey     TEXT,
    status     TEXT,
    content    TEXT,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS counters (
    name  TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
"""


class Database:
    def __init__(self, path: str = "supervisor.db") -> None:
        # check_same_thread=False + explicit lock: we may touch it from the
        # asyncio loop and from executor threads.
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        with self._lock:
            self._conn.executescript(_SCHEMA)
            self._conn.commit()

    # ---- fencing counter (monotonic, global) ----------------------------
    def next_fencing_token(self) -> int:
        with self._lock:
            cur = self._conn.execute(
                "SELECT value FROM counters WHERE name='fencing'"
            ).fetchone()
            value = (cur["value"] if cur else 0) + 1
            self._conn.execute(
                "INSERT INTO counters(name, value) VALUES('fencing', ?) "
                "ON CONFLICT(name) DO UPDATE SET value=excluded.value",
                (value,),
            )
            self._conn.commit()
            return value

    # ---- tasks -----------------------------------------------------------
    def upsert_task(self, t: Task) -> None:
        with self._lock:
            self._conn.execute(
                """INSERT INTO tasks(task_id, description, role_id, status, current_agent_id,
                       attempt_id, fencing_token, lease_id, exhausted_agent_ids,
                       last_activity, updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(task_id) DO UPDATE SET
                       description=excluded.description,
                       role_id=excluded.role_id,
                       status=excluded.status,
                       current_agent_id=excluded.current_agent_id,
                       attempt_id=excluded.attempt_id,
                       fencing_token=excluded.fencing_token,
                       lease_id=excluded.lease_id,
                       exhausted_agent_ids=excluded.exhausted_agent_ids,
                       last_activity=excluded.last_activity,
                       updated_at=excluded.updated_at""",
                (t.task_id, t.description, t.role_id, t.status.value, t.current_agent_id,
                 t.attempt_id, t.fencing_token, t.lease_id,
                 json.dumps(t.exhausted_agent_ids), t.last_activity, t.updated_at),
            )
            self._conn.commit()

    def _row_to_task(self, r: sqlite3.Row) -> Task:
        return Task(
            task_id=r["task_id"], description=r["description"], role_id=r["role_id"],
            status=TaskStatus(r["status"]), current_agent_id=r["current_agent_id"],
            attempt_id=r["attempt_id"], fencing_token=r["fencing_token"],
            lease_id=r["lease_id"],
            exhausted_agent_ids=json.loads(r["exhausted_agent_ids"]),
            last_activity=r["last_activity"], updated_at=r["updated_at"],
        )

    def get_task(self, task_id: str) -> Optional[Task]:
        with self._lock:
            r = self._conn.execute(
                "SELECT * FROM tasks WHERE task_id=?", (task_id,)
            ).fetchone()
            return self._row_to_task(r) if r else None

    def load_active_tasks(self) -> list[Task]:
        """Tasks that are not in a terminal state — the recovery set."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks WHERE status NOT IN ('COMPLETED','FAILED')"
            ).fetchall()
            return [self._row_to_task(r) for r in rows]

    # ---- events (full history / audit) ----------------------------------
    def record_event(self, *, task_id, agent_id, pubkey, status, content,
                     created_at) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO events(task_id, agent_id, pubkey, status, content, created_at)"
                " VALUES(?,?,?,?,?,?)",
                (task_id, agent_id, pubkey, status, content, created_at),
            )
            self._conn.commit()

    def event_count(self) -> int:
        with self._lock:
            return self._conn.execute("SELECT COUNT(*) c FROM events").fetchone()["c"]

    def close(self) -> None:
        with self._lock:
            self._conn.close()

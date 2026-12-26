"""In-memory task cache backed by SQLite. Keeps the authoritative Task objects,
mirrors every change to the DB (so a restart recovers full state), and answers
"which agents are busy" for the registry's next-agent choice.
"""
from __future__ import annotations

import time
import uuid
from typing import Optional

from storage.database import Database
from storage.models import Task, TaskStatus, utc_now_iso


class TaskManager:
    def __init__(self, db: Database) -> None:
        self._db = db
        self._tasks: dict[str, Task] = {}

    # ---- recovery -------------------------------------------------------
    def recover(self) -> list[Task]:
        """Reload non-terminal tasks after a restart."""
        self._tasks = {t.task_id: t for t in self._db.load_active_tasks()}
        return list(self._tasks.values())

    # ---- lifecycle ------------------------------------------------------
    def create(self, role_id: str, description: str,
               task_id: Optional[str] = None) -> Task:
        tid = task_id or f"task-{uuid.uuid4().hex[:8]}"
        if tid in self._tasks:
            return self._tasks[tid]
        t = Task(task_id=tid, description=description, role_id=role_id,
                 status=TaskStatus.PENDING, last_activity=time.time())
        self._persist(t)
        return t

    def get(self, task_id: str) -> Optional[Task]:
        return self._tasks.get(task_id)

    def all_active(self) -> list[Task]:
        return [t for t in self._tasks.values()
                if t.status not in (TaskStatus.COMPLETED, TaskStatus.FAILED)]

    def busy_agent_ids(self, exclude_task: Optional[str] = None) -> set[str]:
        """Agents currently owning a non-terminal task."""
        out: set[str] = set()
        for t in self._tasks.values():
            if t.task_id == exclude_task:
                continue
            if t.status in (TaskStatus.ASSIGNED, TaskStatus.IN_PROGRESS) and t.current_agent_id:
                out.add(t.current_agent_id)
        return out

    # ---- mutations (all persisted) -------------------------------------
    def assign(self, t: Task, agent_id: str, fencing_token: int,
               lease_id: str, attempt_id: int) -> None:
        t.current_agent_id = agent_id
        t.fencing_token = fencing_token
        t.lease_id = lease_id
        t.attempt_id = attempt_id
        t.status = TaskStatus.ASSIGNED
        t.last_activity = time.time()
        self._persist(t)

    def mark_in_progress(self, t: Task) -> None:
        t.status = TaskStatus.IN_PROGRESS
        t.last_activity = time.time()
        self._persist(t)

    def touch(self, t: Task) -> None:
        t.last_activity = time.time()
        self._persist(t)

    def mark_completed(self, t: Task) -> None:
        t.status = TaskStatus.COMPLETED
        t.current_agent_id = None
        self._persist(t)

    def mark_failed(self, t: Task) -> None:
        t.status = TaskStatus.FAILED
        t.current_agent_id = None
        self._persist(t)

    def mark_agent_exhausted(self, t: Task, agent_id: str) -> None:
        if agent_id not in t.exhausted_agent_ids:
            t.exhausted_agent_ids.append(agent_id)
        self._persist(t)

    def _persist(self, t: Task) -> None:
        t.updated_at = utc_now_iso()
        self._tasks[t.task_id] = t
        self._db.upsert_task(t)

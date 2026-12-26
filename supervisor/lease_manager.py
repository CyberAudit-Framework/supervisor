"""Task leases with monotonic fencing tokens.

A lease grants one agent ownership of one task. Every new lease gets a strictly
higher fencing token than any before (persisted counter), so a reconnecting old
owner is detectably stale and can never regain ownership or win a write.
"""
from __future__ import annotations

import time
import uuid

from storage.database import Database
from storage.models import Lease


class LeaseManager:
    def __init__(self, db: Database, lease_timeout: float = 120.0) -> None:
        self._db = db
        self._timeout = lease_timeout
        self._active: dict[str, Lease] = {}   # task_id -> current lease

    def grant(self, task_id: str, agent_id: str, attempt_id: int) -> Lease:
        """Issue a fresh lease for (task, agent). Any previous lease for the task
        is implicitly superseded by the higher fencing token."""
        token = self._db.next_fencing_token()
        lease = Lease(
            task_id=task_id, agent_id=agent_id,
            lease_id=str(uuid.uuid4()), fencing_token=token,
            attempt_id=attempt_id, expires_at=time.time() + self._timeout,
        )
        self._active[task_id] = lease
        return lease

    def restore(self, task) -> Lease:
        """Rebuild an in-memory lease after a restart WITHOUT bumping the fencing
        counter — keep the stored token so the still-running owner stays valid —
        and give it a fresh expiry so inactivity monitoring resumes."""
        lease = Lease(
            task_id=task.task_id, agent_id=task.current_agent_id,
            lease_id=task.lease_id or str(uuid.uuid4()),
            fencing_token=task.fencing_token, attempt_id=task.attempt_id,
            expires_at=time.time() + self._timeout,
        )
        self._active[task.task_id] = lease
        return lease

    def revoke(self, task_id: str) -> None:
        lease = self._active.get(task_id)
        if lease:
            lease.revoked = True

    def current(self, task_id: str):
        return self._active.get(task_id)

    def renew(self, task_id: str) -> None:
        lease = self._active.get(task_id)
        if lease and not lease.revoked:
            lease.expires_at = time.time() + self._timeout

    def is_valid(self, task_id: str, fencing_token: int) -> bool:
        """An agent asks 'is my lease still good?'. Valid iff it is the current,
        non-revoked lease for the task (fencing token matches the latest)."""
        lease = self._active.get(task_id)
        return bool(lease and not lease.revoked
                    and lease.fencing_token == fencing_token)

    def is_stale(self, task_id: str, fencing_token: int) -> bool:
        """A message carrying a token below the current one is stale and must be
        rejected (prevents a zombie old owner from corrupting state)."""
        lease = self._active.get(task_id)
        if lease is None:
            return False
        return fencing_token < lease.fencing_token

    def expired(self, task_id: str, now: float | None = None) -> bool:
        now = time.time() if now is None else now
        lease = self._active.get(task_id)
        return bool(lease and not lease.revoked and now >= lease.expires_at)

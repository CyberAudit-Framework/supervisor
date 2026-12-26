"""The brain. Wires registry + leases + tasks + failure detection + Buzz, and
runs the safety-net failover:

  * Roles run in parallel (collaboration). Each role has its own task.
  * A task has at most ONE active owner at a time.
  * Failover is per role: when a role's current owner fails, the task is handed
    to the next agent in THAT role's backup chain. Other roles are untouched.
  * Success stops that task. When a role's chain is exhausted, that task FAILS;
    other roles keep going.

No LLM is used anywhere here.
"""
from __future__ import annotations

import asyncio
import json
import time
from typing import Optional

from adapters.buzz_adapter import BuzzAdapter
from storage.database import Database
from storage.models import (Envelope, FailureKind, InboundEvent, MsgStatus,
                            Task, TaskStatus, utc_now_iso)
from supervisor.agent_registry import AgentRegistry
from supervisor.failure_detector import FailureDetector, parse_envelope
from supervisor.lease_manager import LeaseManager
from supervisor.task_manager import TaskManager

import logging

log = logging.getLogger("supervisor")


class Orchestrator:
    def __init__(self, *, registry: AgentRegistry, db: Database,
                 adapter: BuzzAdapter, lease_timeout: float = 120.0,
                 verify_grace: float = 30.0,
                 silence_failover: bool = True,
                 workspace_path: str = "/home/kali/audit/current",
                 failure_patterns: Optional[dict] = None) -> None:
        self.workspace_path = workspace_path
        self.registry = registry
        self.db = db
        self.adapter = adapter
        self.tasks = TaskManager(db)
        self.leases = LeaseManager(db, lease_timeout=lease_timeout)
        self.detector = FailureDetector(failure_patterns)
        self._verify_grace = verify_grace
        # When False, the supervisor NEVER fails an agent for being silent; only a
        # real failure logged by the local watcher (or a harness notice) switches.
        self._silence_failover = silence_failover
        # task_id -> deadline by which a silent owner must respond or be declared down
        self._verifying: dict[str, float] = {}
        # task_id -> agent_id of the agent whose work the current owner is resuming
        self._prev_owner: dict[str, str] = {}
        self._stop = asyncio.Event()

    # ---- recovery after restart ----------------------------------------
    def recover(self) -> None:
        for t in self.tasks.recover():
            if t.current_agent_id and t.lease_id and t.status in (
                    TaskStatus.ASSIGNED, TaskStatus.IN_PROGRESS):
                # rebuild the in-memory lease at the STORED fencing token (no bump),
                # with a fresh expiry so inactivity monitoring resumes.
                self.leases.restore(t)
            log.info("recovered task %s (%s) owner=%s", t.task_id,
                     t.status.value, t.current_agent_id)

    # ---- new task -------------------------------------------------------
    async def submit_task(self, role_id: str, description: str,
                          task_id: Optional[str] = None) -> Task:
        if role_id not in self.registry.role_ids():
            raise ValueError(f"unknown role {role_id!r}")
        t = self.tasks.create(role_id, description, task_id)
        await self._assign_to_next(t, first=True)
        return t

    async def _assign_to_next(self, t: Task, *, first: bool = False) -> None:
        exhausted = set(t.exhausted_agent_ids)
        busy = self.tasks.busy_agent_ids(exclude_task=t.task_id)
        agent = self.registry.next_after(t.role_id, exhausted, busy)
        if agent is None:
            # role's backup chain exhausted → this task fails; others continue.
            self.tasks.mark_failed(t)
            log.warning("task %s FAILED — role %r chain exhausted", t.task_id, t.role_id)
            await self._emit(t, MsgStatus.TASK_FAILED, None,
                             note="all agents in role exhausted")
            return
        lease = self.leases.grant(t.task_id, agent.id, attempt_id=t.attempt_id + 1)
        self.tasks.assign(t, agent.id, lease.fencing_token, lease.lease_id, lease.attempt_id)
        verb = "assigned" if first else "takeover"
        log.info("task %s %s -> %s (role %s, attempt %d, fence %d)",
                 t.task_id, verb, agent.id, t.role_id, t.attempt_id, t.fencing_token)
        status = MsgStatus.TASK_ASSIGNED if first else MsgStatus.TAKEOVER_ACCEPTED
        await self._emit(t, status, agent.buzz_pubkey,
                         note=("resume from shared workspace" if not first else "start"))

    # ---- inbound handling ----------------------------------------------
    async def handle_event(self, ev: InboundEvent) -> None:
        # 1) attribute the message by its SIGNED pubkey (only trusted identity)
        env = parse_envelope(ev.content)
        claimed = env.agent_id if env else None
        agent = self.registry.validate_envelope_sender(ev.pubkey, claimed)
        if agent is None:
            log.debug("dropping event from unknown/spoofed sender %s", ev.pubkey[:12])
            return
        self.db.record_event(task_id=(env.task_id if env else None),
                             agent_id=agent.id, pubkey=ev.pubkey,
                             status=(env.status.value if env else "NOTICE"),
                             content=ev.content[:2000], created_at=utc_now_iso())

        # 2) harness failure notice (no envelope) → failure for this agent's task
        if env is None:
            kind = self.detector.classify_notice(ev.content)
            if kind is not None:
                await self._fail_agent_current_task(agent.id, kind)
            else:
                # any ordinary message from the current owner proves it is alive
                for t in self.tasks.all_active():
                    if t.current_agent_id == agent.id:
                        await self._heard_from(t, agent.id)
            return

        # 3) envelope: find the task and check fencing
        t = self.tasks.get(env.task_id)
        if t is None:
            return
        if env.fencing_token is not None and self.leases.is_stale(t.task_id, env.fencing_token):
            log.info("rejecting STALE msg on %s from %s (fence %s < current %s)",
                     t.task_id, agent.id, env.fencing_token, t.fencing_token)
            return
        # a message from someone who is not the current owner is ignored
        if t.current_agent_id != agent.id:
            log.debug("ignoring %s on %s from non-owner %s",
                      env.status.value, t.task_id, agent.id)
            return

        await self._route_envelope(t, env, agent.id)

    async def _heard_from(self, t: Task, agent_id: str) -> None:
        self.leases.renew(t.task_id)
        if self._verifying.pop(t.task_id, None) is not None:
            await self._announce(
                f"✅ [superviseur] {self._name(agent_id)} a répondu, pas de relève.")

    async def _route_envelope(self, t: Task, env: Envelope, agent_id: str) -> None:
        if env.status in (MsgStatus.TASK_ACCEPTED, MsgStatus.TAKEOVER_ACCEPTED,
                          MsgStatus.TASK_STARTED, MsgStatus.TASK_PROGRESS):
            await self._heard_from(t, agent_id)
            if t.status != TaskStatus.IN_PROGRESS:
                self.tasks.mark_in_progress(t)
            else:
                self.tasks.touch(t)
        elif env.status == MsgStatus.TASK_COMPLETED:
            self.leases.revoke(t.task_id)
            self.tasks.mark_completed(t)
            log.info("task %s COMPLETED by %s — no further agent activated",
                     t.task_id, agent_id)
        elif env.status in (MsgStatus.TASK_FAILED, MsgStatus.AGENT_UNAVAILABLE):
            kind = self.detector.classify_envelope(env) or FailureKind.EXECUTION_FAILURE
            await self._on_failure(t, kind)

    async def _fail_agent_current_task(self, agent_id: str, kind: FailureKind) -> None:
        for t in self.tasks.all_active():
            if t.current_agent_id == agent_id:
                await self._on_failure(t, kind)
                return

    async def on_local_failure(self, pubkey: str, kind: FailureKind) -> None:
        """FAST-path entry point, called by the local LogWatcher the instant an
        agent's harness logs a failed turn. Resolves the agent by its signed pubkey
        and fails its CURRENT task — a no-op if it owns none (so a stray log line,
        or the old owner still erroring after a takeover, changes nothing)."""
        agent = self.registry.resolve_sender(pubkey)
        if agent is None:
            log.debug("local failure for unknown pubkey %s — ignored", pubkey[:12])
            return
        self.db.record_event(task_id=None, agent_id=agent.id, pubkey=pubkey,
                             status="LOCAL_FAILURE", content=kind.value,
                             created_at=utc_now_iso())
        await self._fail_agent_current_task(agent.id, kind)

    async def _on_failure(self, t: Task, kind: FailureKind) -> None:
        if t.status in (TaskStatus.COMPLETED, TaskStatus.FAILED):
            return
        failed_agent = t.current_agent_id
        log.warning("task %s: agent %s failed (%s) — safe takeover",
                    t.task_id, failed_agent, kind.value)
        # fence the old owner BEFORE handing over
        self.leases.revoke(t.task_id)
        self._verifying.pop(t.task_id, None)
        if failed_agent:
            # remember whose work the next agent will continue (named in the takeover msg)
            self._prev_owner[t.task_id] = failed_agent
            self.tasks.mark_agent_exhausted(t, failed_agent)
            reason_fr = {
                FailureKind.QUOTA_EXCEEDED: "a atteint sa limite (quota)",
                FailureKind.API_ERROR: "erreur API / provider",
                FailureKind.TIMEOUT: "ne répond plus (cause inconnue)",
                FailureKind.EXECUTION_FAILURE: "a signalé un échec",
                FailureKind.AGENT_UNAVAILABLE: "est hors ligne ou indisponible",
                FailureKind.STALLED: "est en ligne mais ne répond plus "
                                     "(quota ou blocage probable, non prouvé)",
            }.get(kind, "indisponible")
            await self._emit(t, MsgStatus.LEASE_REVOKED,
                             self.registry.by_id(failed_agent).buzz_pubkey
                             if self.registry.by_id(failed_agent) else None,
                             note=reason_fr)
        await self._assign_to_next(t)

    # ---- inactivity watchdog (two-phase: detect → verify → confirm) -----
    async def check_inactivity(self, now: Optional[float] = None) -> None:
        now = time.time() if now is None else now
        for t in self.tasks.all_active():
            if t.status not in (TaskStatus.ASSIGNED, TaskStatus.IN_PROGRESS):
                continue
            if t.task_id in self._verifying:
                # phase 2: in the verification window — confirm only at its end
                if now >= self._verifying[t.task_id]:
                    del self._verifying[t.task_id]
                    cause = await self._classify_silence(t)
                    log.warning("task %s: silence confirmed for %s → %s",
                                t.task_id, t.current_agent_id, cause.value)
                    await self._on_failure(t, cause)
            elif self.leases.expired(t.task_id, now):
                # phase 1: first detection — don't fail yet, open a grace window
                self._verifying[t.task_id] = now + self._verify_grace
                log.info("task %s: %s silent past lease — verifying for %.0fs",
                         t.task_id, t.current_agent_id, self._verify_grace)
                owner = self.registry.by_id(t.current_agent_id)
                await self._send(
                    f"⏳ [superviseur] {self._name(t.current_agent_id)} silencieux. "
                    f"Réponds avec ton avancement sous {int(self._verify_grace)} s, "
                    f"sinon la tâche {t.task_id} passe au backup.",
                    owner.buzz_pubkey if owner else None)

    async def _classify_silence(self, t: Task) -> FailureKind:
        """Distinguish the cause of silence when the info allows:
        presence OFFLINE → crash/PC down (AGENT_UNAVAILABLE);
        presence ONLINE/away but silent → STALLED (quota or blockage, not proven);
        presence UNKNOWN → plain inactivity TIMEOUT."""
        agent = self.registry.by_id(t.current_agent_id) if t.current_agent_id else None
        if agent is None:
            return FailureKind.TIMEOUT
        try:
            pres = await self.adapter.presence([agent.buzz_pubkey])
        except Exception:
            pres = {}
        status = pres.get(agent.buzz_pubkey.lower(), "")
        if status == "offline":
            return FailureKind.AGENT_UNAVAILABLE      # crash / machine down
        if status in ("online", "away"):
            return FailureKind.STALLED                # quota or blockage: not proven
        return FailureKind.TIMEOUT                    # cannot tell

    def _name(self, agent_id: Optional[str]) -> str:
        a = self.registry.by_id(agent_id) if agent_id else None
        return f"@{a.buzz_name.lstrip('@')}" if a else "?"

    async def _announce(self, text: str) -> None:
        """Post a plain readable line in the channel (no envelope) so the whole
        team sees supervisor activity even mid-verification."""
        await self._send(text, None)

    # ---- outbound envelope ---------------------------------------------
    def _human_line(self, t: Task, status: MsgStatus, note: str) -> str:
        """A readable sentence posted IN THE CHANNEL so every member (on any PC)
        sees the failover happen — this is what makes a cross-PC limit/takeover
        visible to all on Buzz, not just to the supervisor."""
        agent = self.registry.by_id(t.current_agent_id) if t.current_agent_id else None
        name = f"@{agent.buzz_name.lstrip('@')}" if agent else "?"
        if status == MsgStatus.TASK_ASSIGNED:
            return f"🟢 [superviseur] Tâche {t.task_id} ({t.role_id}) assignée à {name} — démarrage."
        if status == MsgStatus.TAKEOVER_ACCEPTED:
            prev = self._prev_owner.get(t.task_id)
            prev_name = self._name(prev) if prev else "l'agent précédent"
            return f"🔄 [superviseur] {name}, continue la tâche de {prev_name}."
        if status == MsgStatus.LEASE_REVOKED:
            reason = note or "indisponible"
            return (f"⚠️ [superviseur] {name} {reason} → lease révoquée, "
                    f"bascule sur l'agent de secours du rôle {t.role_id}.")
        if status == MsgStatus.TASK_FAILED:
            return (f"⛔ [superviseur] Tâche {t.task_id} ({t.role_id}) ÉCHOUÉE — "
                    f"tous les agents de secours du rôle sont épuisés.")
        return f"[superviseur] {status.value} — tâche {t.task_id}"

    async def _emit(self, t: Task, status: MsgStatus,
                   mention_pubkey: Optional[str], note: str = "") -> None:
        # Channel messages are human-readable ONLY — no machine envelope / JSON.
        # (Task state, fencing tokens and leases live in the DB, not in the channel.)
        human = self._human_line(t, status, note)
        # The task description is shown only on the FIRST assignment, never on a
        # takeover: the backup is just told to continue the previous agent's task.
        if status == MsgStatus.TASK_ASSIGNED:
            human += f"\nTâche : {t.description}"
        await self._send(human, mention_pubkey)

    async def _send(self, content: str, mention_pubkey: Optional[str]) -> None:
        """A lost message would strand the task, so retry short relay hiccups."""
        for attempt in range(3):
            try:
                await self.adapter.send(content, mention_pubkey=mention_pubkey)
                return
            except Exception:
                log.exception("send failed (try %d/3)", attempt + 1)
                if attempt < 2:
                    await asyncio.sleep(2 * (attempt + 1))
        log.error("message NOT delivered: %s", content[:200])

    # ---- run loop -------------------------------------------------------
    async def run(self, inactivity_poll: float = 10.0) -> None:
        self.recover()
        watchdog = asyncio.create_task(self._watchdog(inactivity_poll))
        try:
            async for ev in self.adapter.events():
                if self._stop.is_set():
                    break
                try:
                    await self.handle_event(ev)
                except Exception:  # never let one bad event kill the loop
                    log.exception("error handling event %s", ev.event_id)
        finally:
            watchdog.cancel()

    async def _watchdog(self, poll: float) -> None:
        if not self._silence_failover:
            log.info("silence/lease watchdog disabled — failover is driven only by the "
                     "local log watcher (real failures), never by silence")
            return
        while not self._stop.is_set():
            await asyncio.sleep(poll)
            try:
                await self.check_inactivity()
            except Exception:
                log.exception("watchdog error")

    def stop(self) -> None:
        self._stop.set()

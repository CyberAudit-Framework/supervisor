"""Buzz adapter — the ONLY place that talks to the relay. Everything uses verified
Buzz surfaces (NIP-29 kind:9 messages, signed-pubkey sender). No invented APIs.

Three implementations:
  * BuzzAdapter        — abstract interface the orchestrator depends on.
  * CliBuzzAdapter     — real: shells out to the `buzz` CLI (send) and polls
                         `buzz messages get --since` (receive). Optionally a
                         nostr-sdk WS subscription can replace the poller.
  * SimulatedBuzzAdapter — in-memory, for unit tests and dry runs (no relay).

Sending:  `buzz messages send --channel <uuid> --content <text> --mention <hex>`
Receiving: `buzz messages get --channel <uuid> --since <ts> --limit N` → JSON list
           of events, each with a signed `pubkey` (relay-verified). That pubkey is
           the only trusted sender identity.
"""
from __future__ import annotations

import abc
import asyncio
import json
import subprocess
import time
from typing import AsyncIterator, Optional

from storage.models import InboundEvent


class BuzzAdapter(abc.ABC):
    @abc.abstractmethod
    async def send(self, content: str, mention_pubkey: Optional[str] = None) -> None:
        ...

    @abc.abstractmethod
    def events(self) -> AsyncIterator[InboundEvent]:
        """Async iterator of inbound kind:9 events, newest delivered as they arrive."""
        ...

    async def presence(self, pubkeys: list[str]) -> dict[str, str]:
        """Map pubkey -> presence status (online/away/offline). Empty/unknown
        entries are simply absent. Used to tell a crash (offline) from a
        quota-stuck-but-alive agent (still online). Default: unknown."""
        return {}

    async def close(self) -> None:  # pragma: no cover - default no-op
        return None


class CliBuzzAdapter(BuzzAdapter):
    """Real adapter over the `buzz` CLI. Poll-based receive (the CLI is one-shot
    JSON); swap in a nostr-sdk WS subscription for push delivery if desired.

    Requires: the supervisor's own BUZZ_PRIVATE_KEY (nsec) + BUZZ_RELAY_URL in the
    environment, and the supervisor key must be a MEMBER of `channel_uuid`.
    """

    def __init__(self, channel_uuid: str, *, buzz_bin: str = "buzz",
                 poll_interval: float = 5.0, env: Optional[dict] = None) -> None:
        self._channel = channel_uuid
        self._bin = buzz_bin
        self._poll = poll_interval
        self._env = env
        self._since = int(time.time())
        self._seen: set[str] = set()

    async def send(self, content: str, mention_pubkey: Optional[str] = None) -> None:
        args = [self._bin, "messages", "send", "--channel", self._channel,
                "--content", content]
        if mention_pubkey:
            args += ["--mention", mention_pubkey]
        proc = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            env=self._env,
        )
        _, err = await proc.communicate()
        if proc.returncode != 0:
            raise RuntimeError(f"buzz messages send failed: {err.decode(errors='replace')}")

    async def _poll_once(self) -> list[InboundEvent]:
        args = [self._bin, "messages", "get", "--channel", self._channel,
                "--since", str(self._since), "--limit", "100"]
        proc = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            env=self._env,
        )
        out, err = await proc.communicate()
        if proc.returncode != 0:
            raise RuntimeError(f"buzz messages get failed: {err.decode(errors='replace')}")
        try:
            rows = json.loads(out.decode() or "[]")
        except json.JSONDecodeError:
            return []
        events: list[InboundEvent] = []
        for r in rows:
            eid = r.get("id") or ""
            if eid in self._seen:
                continue
            self._seen.add(eid)
            created = int(r.get("created_at", 0))
            self._since = max(self._since, created)
            events.append(InboundEvent(
                pubkey=(r.get("pubkey") or "").lower(),
                content=r.get("content") or "",
                event_id=eid, created_at=created, channel_uuid=self._channel,
            ))
        return events

    async def events(self) -> AsyncIterator[InboundEvent]:
        while True:
            try:
                for ev in await self._poll_once():
                    yield ev
            except RuntimeError:
                # transient relay/CLI hiccup — back off and keep polling
                await asyncio.sleep(self._poll)
                continue
            await asyncio.sleep(self._poll)

    async def presence(self, pubkeys: list[str]) -> dict[str, str]:
        if not pubkeys:
            return {}
        args = [self._bin, "users", "presence", "--pubkeys", ",".join(pubkeys)]
        proc = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            env=self._env,
        )
        out, _ = await proc.communicate()
        if proc.returncode != 0:
            return {}
        try:
            rows = json.loads(out.decode() or "[]")
        except json.JSONDecodeError:
            return {}
        result: dict[str, str] = {}
        for r in rows:
            pk = (r.get("pubkey") or "").lower()
            status = r.get("status") or r.get("content") or ""
            if pk and status:
                result[pk] = status
        return result


class SimulatedBuzzAdapter(BuzzAdapter):
    """In-memory adapter for tests / dry runs. Inject inbound events with
    `inject(...)`; sent messages are recorded in `.sent` for assertions."""

    def __init__(self) -> None:
        self._in: asyncio.Queue[InboundEvent] = asyncio.Queue()
        self.sent: list[tuple[str, Optional[str]]] = []
        self.presence_map: dict[str, str] = {}   # tests set pubkey -> status
        self._closed = False

    async def send(self, content: str, mention_pubkey: Optional[str] = None) -> None:
        self.sent.append((content, mention_pubkey))

    async def presence(self, pubkeys: list[str]) -> dict[str, str]:
        return {pk: self.presence_map[pk] for pk in pubkeys if pk in self.presence_map}

    def inject(self, ev: InboundEvent) -> None:
        self._in.put_nowait(ev)

    async def events(self) -> AsyncIterator[InboundEvent]:
        while not self._closed:
            ev = await self._in.get()
            if ev is None:  # sentinel
                break
            yield ev

    async def close(self) -> None:
        self._closed = True
        self._in.put_nowait(None)  # type: ignore[arg-type]

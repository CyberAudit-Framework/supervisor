"""Domain types for the failover supervisor.

Pure data + enums only. No I/O here so the core logic stays unit-testable
without Buzz or a database.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Optional


def utc_now_iso() -> str:
    """ISO-8601 UTC timestamp (used in protocol envelopes)."""
    return datetime.now(timezone.utc).isoformat()


_BECH32_CHARSET = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"


def _bech32_to_hex(bech: str) -> Optional[str]:
    """Decode a Nostr bech32 identity (npub1.../nsec1...) to its 64-char hex.
    Returns None if it is not valid bech32. No external dependency."""
    s = bech.strip().lower()
    pos = s.rfind("1")
    if pos < 1 or pos + 7 > len(s):
        return None
    data = []
    for c in s[pos + 1:]:
        d = _BECH32_CHARSET.find(c)
        if d == -1:
            return None
        data.append(d)
    if len(data) < 6:
        return None
    acc = bits = 0
    out = bytearray()
    for v in data[:-6]:              # drop the 6-char checksum
        acc = (acc << 5) | v
        bits += 5
        if bits >= 8:
            bits -= 8
            out.append((acc >> bits) & 0xFF)
    return out.hex()


def normalize_pubkey(value: str) -> str:
    """Accept a Buzz pubkey as 64-char hex OR as an npub1... bech32 string and
    return it as lowercase 64-char hex. Raises ValueError if neither.
    Lets config.yaml hold whichever form the user copied from Buzz."""
    raw = (value or "").strip()
    low = raw.lower()
    if len(low) == 64 and all(c in "0123456789abcdef" for c in low):
        return low
    if low.startswith("npub1"):
        hex_pk = _bech32_to_hex(low)
        if hex_pk and len(hex_pk) == 64:
            return hex_pk
    raise ValueError(
        f"buzz_pubkey must be 64-hex or an npub1... key, got {value!r}"
    )


class TaskStatus(str, Enum):
    PENDING = "PENDING"            # created, not yet assigned
    ASSIGNED = "ASSIGNED"          # handed to an agent, not yet started
    IN_PROGRESS = "IN_PROGRESS"    # agent reported TASK_STARTED / TASK_PROGRESS
    COMPLETED = "COMPLETED"        # success — terminal
    FAILED = "FAILED"              # whole configured chain exhausted — terminal


# Inbound/outbound application-layer statuses carried inside kind:9 content.
class MsgStatus(str, Enum):
    TASK_ASSIGNED = "TASK_ASSIGNED"
    TASK_ACCEPTED = "TASK_ACCEPTED"
    TASK_STARTED = "TASK_STARTED"
    TASK_PROGRESS = "TASK_PROGRESS"
    TASK_COMPLETED = "TASK_COMPLETED"
    TASK_FAILED = "TASK_FAILED"
    AGENT_UNAVAILABLE = "AGENT_UNAVAILABLE"
    TAKEOVER_REQUESTED = "TAKEOVER_REQUESTED"
    TAKEOVER_ACCEPTED = "TAKEOVER_ACCEPTED"
    LEASE_REVOKED = "LEASE_REVOKED"


class FailureKind(str, Enum):
    QUOTA_EXCEEDED = "quota_exceeded"
    API_ERROR = "api_error"
    TIMEOUT = "timeout"
    EXECUTION_FAILURE = "execution_failure"
    AGENT_UNAVAILABLE = "agent_unavailable"
    STALLED = "stalled"                   # online but silent: quota or blockage, not proven


@dataclass(frozen=True)
class AgentConfig:
    """One agent as declared in config.yaml, inside a role. `id` is permanent and
    internal; the Buzz identity is configurable and separate. `role_id` is the
    role this agent serves (its failover group); `priority` orders agents WITHIN
    that role (1 = primary, 2 = first backup, ...)."""
    id: str
    buzz_name: str
    buzz_pubkey: str
    priority: int
    role_id: str = ""
    enabled: bool = True

    def __post_init__(self) -> None:
        try:
            pk = normalize_pubkey(self.buzz_pubkey)   # accepts hex or npub1...
        except ValueError as e:
            raise ValueError(f"agent {self.id!r}: {e}") from None
        # frozen dataclass: store the normalized hex so log matching / relay use it.
        object.__setattr__(self, "buzz_pubkey", pk)


@dataclass
class InboundEvent:
    """A Nostr kind:9 event the adapter pushed/polled. `pubkey` is the signed,
    relay-verified sender — the ONLY trusted identity."""
    pubkey: str
    content: str
    event_id: str
    created_at: int                       # unix seconds
    channel_uuid: str = ""


@dataclass
class Envelope:
    """Application-layer JSON parsed out of a message body. Advisory only —
    attribution comes from the carrying event's pubkey, not from agent_id here."""
    task_id: str
    status: MsgStatus
    agent_id: Optional[str] = None
    attempt_id: Optional[int] = None
    lease_id: Optional[str] = None
    fencing_token: Optional[int] = None
    timestamp: str = field(default_factory=utc_now_iso)
    raw: dict = field(default_factory=dict)


@dataclass
class Lease:
    task_id: str
    agent_id: str
    lease_id: str
    fencing_token: int
    attempt_id: int
    expires_at: float                     # monotonic-ish epoch seconds
    revoked: bool = False


@dataclass
class Task:
    task_id: str
    description: str
    role_id: str = ""                     # the role (failover group) this task belongs to
    status: TaskStatus = TaskStatus.PENDING
    current_agent_id: Optional[str] = None
    attempt_id: int = 0
    fencing_token: int = 0
    lease_id: Optional[str] = None
    # agent ids that already failed this task (so we never re-pick them)
    exhausted_agent_ids: list = field(default_factory=list)
    last_activity: float = 0.0            # epoch seconds, reset on progress
    updated_at: str = field(default_factory=utc_now_iso)

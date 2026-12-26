"""Failure detection — pure pattern + timer logic. No LLM is ever used to decide
whether an agent failed.

Two sources of truth:
  1. Explicit protocol envelopes (TASK_FAILED, AGENT_UNAVAILABLE) parsed from a
     message body.
  2. The buzz-acp harness's own visible failure notices, which it posts (kind:9)
     from the agent's pubkey after it exhausts retries or hits an auth error.
     Wording is matched by CONFIGURABLE regexes (harness text can change).
Plus an inactivity timeout handled by the orchestrator via the lease.
"""
from __future__ import annotations

import json
import re
from typing import Optional

from storage.models import Envelope, FailureKind, MsgStatus

# Default harness-notice patterns (buzz-acp v0.5.x). Override via config.yaml →
# failure_patterns. Matched case-insensitively against message content.
DEFAULT_PATTERNS: dict[str, str] = {
    "notice_signature": r"^\W*I couldn't process the last request",
    FailureKind.EXECUTION_FAILURE.value:
        r"authentication failed|please re-authenticate",
    FailureKind.TIMEOUT.value:
        r"exceeded the maximum duration",
    FailureKind.QUOTA_EXCEEDED.value:
        r"usage limit|hit your limit|rate.?limit|quota|429",
    FailureKind.API_ERROR.value:
        r"couldn't process the last request after multiple retries",
}


def parse_envelope(content: str) -> Optional[Envelope]:
    """Extract a JSON protocol envelope embedded in a message body. Tolerates
    surrounding prose by scanning for the first {...} block. Returns None if no
    valid envelope with a known status is found."""
    if not content:
        return None
    candidates = []
    # whole string first, then any embedded object
    candidates.append(content.strip())
    m = re.search(r"\{.*\}", content, re.DOTALL)
    if m:
        candidates.append(m.group(0))
    for c in candidates:
        try:
            obj = json.loads(c)
        except (json.JSONDecodeError, TypeError):
            continue
        if not isinstance(obj, dict):
            continue
        status_raw = obj.get("status")
        task_id = obj.get("task_id")
        if not status_raw or not task_id:
            continue
        try:
            status = MsgStatus(status_raw)
        except ValueError:
            continue
        ft = obj.get("fencing_token")
        return Envelope(
            task_id=str(task_id), status=status,
            agent_id=obj.get("agent_id"),
            attempt_id=obj.get("attempt_id"),
            lease_id=obj.get("lease_id"),
            fencing_token=int(ft) if ft is not None else None,
            timestamp=obj.get("timestamp") or "",
            raw=obj,
        )
    return None


class FailureDetector:
    def __init__(self, patterns: Optional[dict[str, str]] = None) -> None:
        pats = {**DEFAULT_PATTERNS, **(patterns or {})}
        self._signature = re.compile(pats.pop("notice_signature"), re.IGNORECASE)
        self._patterns = {k: re.compile(v, re.IGNORECASE) for k, v in pats.items()}

    def classify_notice(self, content: str) -> Optional[FailureKind]:
        """Does this message read like a harness failure notice? Returns the
        FailureKind, or None if it is not a failure notice."""
        # Only the harness's own notice counts. A pentester writing "429" or
        # "quota" in its findings must never trigger a takeover.
        if not content or not self._signature.search(content[:200]):
            return None
        for kind, rx in self._patterns.items():
            if rx.search(content):
                return FailureKind(kind)
        return FailureKind.API_ERROR

    def classify_envelope(self, env: Envelope) -> Optional[FailureKind]:
        """A confirmed failure signalled explicitly by the agent."""
        if env.status == MsgStatus.TASK_FAILED:
            return FailureKind.EXECUTION_FAILURE
        if env.status == MsgStatus.AGENT_UNAVAILABLE:
            return FailureKind.AGENT_UNAVAILABLE
        return None

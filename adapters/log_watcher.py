"""Local-log failure detector for buzz-acp agents — the FAST path.

Why this exists
---------------
When an agent's model runs out of quota/credit it stops talking, but the harness
(buzz-acp) keeps a *local* log on the agent's own PC. It writes the failure the
instant the turn fails — long before it posts a public notice to the channel
(observed ~21 min later, after its 10-retry budget). This watcher tails those local
logs and reports the failure to the orchestrator within ~1 s, so the backup takes
over fast. It uses no LLM and no tokens.

What it keys on (provider-independent)
--------------------------------------
buzz-acp writes, at the end of every failed turn (Rust `tracing` format)::

    <ISO-UTC> WARN buzz_acp: agent_returned (application error - pipe intact) \
        agent=0 outcome="error" configured_model=<...> pid=<...> \
        error=Agent reported error (code -32603): Internal error: insufficient credit

The DECISION anchor is the stable pair the HARNESS itself emits::

    event `agent_returned`  +  field  outcome="error"

It is identical across providers (DeepSeek, GLM, sandbase...). The variable
`error=` text is used ONLY to LABEL the cause, never to decide the switch.

Safeguards (see the project notes)
----------------------------------
* ANSI colour codes split the fields in the raw file (outcome<ansi>=<ansi>"error"),
  so every line is stripped of ANSI before matching.
* History is never replayed: files present at startup are opened at EOF, and any
  line whose timestamp predates the watcher's start floor is ignored (also covers
  log rotation).
* A detected failure only triggers a takeover if that agent is the CURRENT owner of
  a live task — enforced by the orchestrator, not here.
* Terminal causes (insufficient credit, auth) fire on the 1st occurrence; ambiguous
  causes need `debounce_count` hits within `debounce_window` seconds. After a fire,
  a short cooldown per agent avoids re-firing while the dead agent keeps logging
  errors during its own retries.
"""
from __future__ import annotations

import asyncio
import glob
import logging
import os
import re
import time
from datetime import datetime
from typing import Awaitable, Callable, Iterable, Optional

from storage.models import FailureKind

log = logging.getLogger("supervisor.logwatcher")

_ANSI = re.compile(r"\x1b\[[0-9;]*m")
_TS = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z)")
_ERROR_TAIL = re.compile(r"error=(.*)$")

# error= text -> FailureKind. SPECIFIC / terminal patterns first; generic last, so
# "... code -32603 ... insufficient credit" classifies as quota, not api_error.
DEFAULT_CAUSE_PATTERNS: "dict[str, str]" = {
    FailureKind.QUOTA_EXCEEDED.value:
        r"insufficient\s+credit|insufficient_quota|usage\s+limit|\bquota\b|"
        r"rate.?limit|\b429\b|\b402\b|payment\s+required|balance",
    FailureKind.EXECUTION_FAILURE.value:
        r"authentication failed|please re-authenticate|unauthorized|\b401\b",
    FailureKind.TIMEOUT.value:
        r"exceeded the maximum duration|timed out|\btimeout\b",
    FailureKind.API_ERROR.value:
        r"code -32603|internal error|model not found|provider",
}

DEFAULT_TERMINAL_CAUSES = frozenset(
    {FailureKind.QUOTA_EXCEEDED, FailureKind.EXECUTION_FAILURE}
)

FailureCallback = Callable[[str, FailureKind], Awaitable[None]]


def strip_ansi(s: str) -> str:
    """Remove terminal colour codes so the fields join back up."""
    return _ANSI.sub("", s)


class _Classifier:
    """Maps the free-text `error=` tail to a FailureKind. Order matters: the first
    matching rule wins, so terminal/specific patterns are declared first."""

    def __init__(self, patterns: Optional["dict[str, str]"] = None) -> None:
        pats = patterns or DEFAULT_CAUSE_PATTERNS
        self._rules = [(FailureKind(k), re.compile(v, re.IGNORECASE))
                       for k, v in pats.items()]

    def classify(self, error_text: str) -> FailureKind:
        for kind, rx in self._rules:
            if rx.search(error_text):
                return kind
        return FailureKind.API_ERROR          # unknown wording still fails over


class LogWatcher:
    """Tails buzz-acp agent logs and calls `on_failure(pubkey, kind)` when an agent
    fails a turn. One watcher covers every agent whose log lives in `logs_dir` on
    THIS PC; it matches a log file to an agent by the pubkey at the start of the
    filename (``<pubkey>__<owner>.log``)."""

    def __init__(self, *, logs_dir: str, pubkeys: Iterable[str],
                 on_failure: FailureCallback,
                 cause_patterns: Optional["dict[str, str]"] = None,
                 terminal_causes: Optional[Iterable[FailureKind]] = None,
                 debounce_count: int = 3, debounce_window: float = 30.0,
                 poll_interval: float = 1.0,
                 clock: Callable[[], float] = time.time,
                 floor: Optional[float] = None) -> None:
        self._logs_dir = logs_dir
        self._pubkeys = {pk.lower() for pk in pubkeys}
        self._on_failure = on_failure
        self._classifier = _Classifier(cause_patterns)
        self._terminal = (frozenset(terminal_causes) if terminal_causes
                          else DEFAULT_TERMINAL_CAUSES)
        self._debounce_count = max(1, int(debounce_count))
        self._debounce_window = float(debounce_window)
        self._poll = float(poll_interval)
        self._clock = clock
        self._floor = floor                   # set at run() start if None
        self._offsets: "dict[str, int]" = {}  # path -> byte offset already read
        self._buf: "dict[str, str]" = {}      # path -> trailing partial line
        self._hits: "dict[str, list]" = {}    # pubkey -> recent non-terminal hit times
        self._cooldown_until: "dict[str, float]" = {}
        self._stop = False

    # ---- pure helpers (unit-testable) -----------------------------------
    def match_failure_line(self, raw: str) -> Optional[FailureKind]:
        """Return the FailureKind if `raw` is a failed-turn verdict, else None."""
        line = strip_ansi(raw)
        if "agent_returned" not in line or 'outcome="error"' not in line:
            return None
        m = _ERROR_TAIL.search(line)
        return self._classifier.classify(m.group(1) if m else line)

    @staticmethod
    def line_time(raw: str) -> Optional[float]:
        """Epoch seconds from the line's leading ISO-UTC timestamp, or None."""
        m = _TS.search(strip_ansi(raw))
        if not m:
            return None
        try:
            return datetime.fromisoformat(m.group(1)).timestamp()
        except ValueError:
            return None

    # ---- decision (debounce + cooldown) ---------------------------------
    async def process_line(self, pubkey: str, raw: str) -> None:
        ts = self.line_time(raw)
        if ts is not None and self._floor is not None and ts < self._floor:
            return                                     # pre-floor history: ignore
        kind = self.match_failure_line(raw)
        if kind is None:
            return
        await self._consider(pubkey.lower(), kind)

    async def _consider(self, pubkey: str, kind: FailureKind) -> None:
        now = self._clock()
        if now < self._cooldown_until.get(pubkey, 0.0):
            return                                     # just fired; let it settle
        if kind in self._terminal:
            await self._fire(pubkey, kind, now)
            return
        hits = self._hits.setdefault(pubkey, [])
        hits.append(now)
        cutoff = now - self._debounce_window
        hits[:] = [h for h in hits if h >= cutoff]
        if len(hits) >= self._debounce_count:
            await self._fire(pubkey, kind, now)

    async def _fire(self, pubkey: str, kind: FailureKind, now: float) -> None:
        self._hits.pop(pubkey, None)
        self._cooldown_until[pubkey] = now + self._debounce_window
        log.warning("local failure for %s: %s", pubkey[:12], kind.value)
        await self._on_failure(pubkey, kind)

    # ---- file tailing ---------------------------------------------------
    def _pubkey_for(self, path: str) -> Optional[str]:
        name = os.path.basename(path).lower()
        for pk in self._pubkeys:
            if name.startswith(pk):
                return pk
        return None

    def _read_new(self, path: str, offset: int) -> "tuple[str, int]":
        with open(path, "rb") as f:
            f.seek(offset)
            data = f.read()
            new_off = f.tell()
        return data.decode("utf-8", "replace"), new_off

    async def _poll_once(self) -> None:
        for path in glob.glob(os.path.join(self._logs_dir, "*.log")):
            pk = self._pubkey_for(path)
            if not pk:
                continue
            try:
                size = os.path.getsize(path)
            except OSError:
                continue
            offset = self._offsets.get(path, 0)
            if size < offset:                          # rotated / truncated
                offset = 0
                self._buf.pop(path, None)
            if size <= offset:
                self._offsets[path] = size
                continue
            text, new_off = self._read_new(path, offset)
            self._offsets[path] = new_off
            buf = self._buf.get(path, "") + text
            parts = buf.split("\n")
            self._buf[path] = parts.pop()              # keep trailing partial line
            for ln in parts:
                ln = ln.rstrip("\r")
                if ln:
                    await self.process_line(pk, ln)

    async def run(self) -> None:
        """Main loop. Registers existing files at EOF (ignore history), then polls."""
        if self._floor is None:
            self._floor = self._clock()
        for path in glob.glob(os.path.join(self._logs_dir, "*.log")):
            if self._pubkey_for(path):
                try:
                    self._offsets[path] = os.path.getsize(path)   # start at EOF
                except OSError:
                    self._offsets[path] = 0
        log.info("log watcher started on %s (%d agent key(s))",
                 self._logs_dir, len(self._pubkeys))
        while not self._stop:
            try:
                await self._poll_once()
            except Exception:                          # never die on one bad poll
                log.exception("log watcher poll error")
            await asyncio.sleep(self._poll)

    def stop(self) -> None:
        self._stop = True

"""Read-only view of the shared Kali audit workspace over SSH.

The supervisor never writes here and never deletes evidence — it only reads to
confirm the resume context exists before a takeover, and to know the last
verified checkpoint. Both agents read/write these same paths over SSH, so
evidence is never duplicated between PCs.
"""
from __future__ import annotations

import asyncio
import shlex
from dataclasses import dataclass
from typing import Optional


@dataclass
class WorkspaceSnapshot:
    has_scope: bool
    has_plan: bool
    has_state: bool
    findings: list[str]
    evidence: list[str]
    last_checkpoint: Optional[str]


class KaliWorkspace:
    def __init__(self, path: str, *, ssh_host: str = "kali",
                 ssh_bin: str = "ssh") -> None:
        self._path = path.rstrip("/")
        self._host = ssh_host
        self._ssh = ssh_bin

    async def _run(self, remote_cmd: str) -> tuple[int, str]:
        proc = await asyncio.create_subprocess_exec(
            self._ssh, self._host, remote_cmd,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        out, _ = await proc.communicate()
        return proc.returncode, out.decode(errors="replace")

    async def snapshot(self) -> WorkspaceSnapshot:
        p = shlex.quote(self._path)
        # one round-trip: test files + list findings/evidence + tail STATE.md
        script = (
            f'cd {p} 2>/dev/null || exit 9; '
            f'echo "SCOPE:$([ -f scope.md ] && echo 1 || echo 0)"; '
            f'echo "PLAN:$([ -f plan.md ] && echo 1 || echo 0)"; '
            f'echo "STATE:$([ -f STATE.md ] && echo 1 || echo 0)"; '
            f'echo "FINDINGS:"; ls -1 findings 2>/dev/null; '
            f'echo "EVIDENCE:"; ls -1 evidence 2>/dev/null; '
            f'echo "CHECKPOINT:"; grep -i "checkpoint" STATE.md 2>/dev/null | tail -1'
        )
        rc, out = await self._run(script)
        if rc == 9:
            return WorkspaceSnapshot(False, False, False, [], [], None)
        return self._parse(out)

    @staticmethod
    def _parse(out: str) -> WorkspaceSnapshot:
        has = {"SCOPE": False, "PLAN": False, "STATE": False}
        findings: list[str] = []
        evidence: list[str] = []
        checkpoint: Optional[str] = None
        section = None
        for line in out.splitlines():
            if line.startswith(("SCOPE:", "PLAN:", "STATE:")):
                k, v = line.split(":", 1)
                has[k] = v.strip() == "1"
                section = None
            elif line == "FINDINGS:":
                section = "f"
            elif line == "EVIDENCE:":
                section = "e"
            elif line == "CHECKPOINT:":
                section = "c"
            elif section == "f" and line.strip():
                findings.append(line.strip())
            elif section == "e" and line.strip():
                evidence.append(line.strip())
            elif section == "c" and line.strip():
                checkpoint = line.strip()
        return WorkspaceSnapshot(has["SCOPE"], has["PLAN"], has["STATE"],
                                 findings, evidence, checkpoint)

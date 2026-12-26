"""Entry point. Loads config, connects to Buzz, recovers state, runs the loop.

Usage:
    python main.py                      # run the supervisor (foreground)
    python main.py --submit <role_id> "task description"   # queue one task then run
    python main.py --config other.yaml

Background on Windows: see scripts/ (start.ps1 / stop.ps1).
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sys

import yaml

from adapters.buzz_adapter import CliBuzzAdapter
from adapters.log_watcher import LogWatcher
from storage.database import Database
from storage.models import FailureKind
from supervisor.agent_registry import AgentRegistry
from supervisor.orchestrator import Orchestrator


def load_config(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def build(cfg: dict) -> tuple[Orchestrator, Database]:
    sup = cfg["supervisor"]
    nsec_env = sup.get("buzz_private_key_env", "SUP_NSEC")
    nsec = os.environ.get(nsec_env)
    env = dict(os.environ)
    if nsec:
        env["BUZZ_PRIVATE_KEY"] = nsec
    env["BUZZ_RELAY_URL"] = sup["relay_url"]

    registry = AgentRegistry.from_config(cfg["roles"])
    db = Database(cfg.get("storage", {}).get("db_path", "supervisor.db"))
    adapter = CliBuzzAdapter(
        sup["channel_uuid"], buzz_bin=sup.get("buzz_bin", "buzz"),
        poll_interval=float(sup.get("poll_interval_seconds", 5)), env=env,
    )
    lease_timeout = float(
        cfg.get("fallback", {}).get("execution", {}).get("lease_timeout_seconds", 120)
    )
    orch = Orchestrator(
        registry=registry, db=db, adapter=adapter,
        lease_timeout=lease_timeout,
        verify_grace=float(cfg.get("fallback", {}).get("execution", {})
                           .get("verify_grace_seconds", 60)),
        silence_failover=bool(cfg.get("fallback", {}).get("execution", {})
                              .get("silence_failover", True)),
        workspace_path=cfg.get("shared_workspace", {}).get(
            "path", "/home/kali/audit/current"),
        failure_patterns=cfg.get("failure_patterns"),
    )
    return orch, db


def build_log_watcher(cfg: dict, orch: Orchestrator) -> "LogWatcher | None":
    """Create the local-log fast detector, or None if it is disabled / unconfigured.
    Watches the buzz-acp log of every configured agent whose log lives on THIS PC."""
    ld = cfg.get("local_detection", {})
    logs_dir = cfg.get("supervisor", {}).get("logs_dir")
    if not logs_dir or not ld.get("enabled", True):
        return None
    logs_dir = os.path.expandvars(os.path.expanduser(logs_dir))
    pubkeys = {a.buzz_pubkey for rid in orch.registry.role_ids()
               for a in orch.registry.chain(rid)}
    terminal = [FailureKind(c) for c in ld.get("terminal_causes", [])] or None
    return LogWatcher(
        logs_dir=logs_dir, pubkeys=pubkeys, on_failure=orch.on_local_failure,
        cause_patterns=cfg.get("cause_patterns"),
        terminal_causes=terminal,
        debounce_count=int(ld.get("debounce_count", 3)),
        debounce_window=float(ld.get("debounce_window_seconds", 30)),
        poll_interval=float(ld.get("poll_interval_seconds", 1)),
    )


async def amain(args: argparse.Namespace) -> None:
    cfg = load_config(args.config)
    if cfg["supervisor"].get("channel_uuid", "").startswith("REPLACE"):
        logging.getLogger("supervisor").warning(
            "channel_uuid is still the placeholder — edit config.yaml before a real run")
    orch, db = build(cfg)

    loop = asyncio.get_running_loop()
    for sig in (getattr(signal, "SIGINT", None), getattr(signal, "SIGTERM", None)):
        if sig is not None:
            try:
                loop.add_signal_handler(sig, orch.stop)
            except NotImplementedError:  # Windows
                pass

    orch.recover()
    if args.submit:
        role_id, description = args.submit
        await orch.submit_task(role_id, description)

    # FAST path: tail the agents' local buzz-acp logs (detect a failure in ~1 s
    # instead of waiting ~minutes for the public channel notice).
    watcher = build_log_watcher(cfg, orch)
    watcher_task = asyncio.create_task(watcher.run()) if watcher else None

    try:
        await orch.run()
    finally:
        if watcher is not None:
            watcher.stop()
        if watcher_task is not None:
            watcher_task.cancel()
        await orch.adapter.close()
        db.close()


def main() -> None:
    p = argparse.ArgumentParser(description="Pentester failover supervisor")
    p.add_argument("--config", default="config.yaml")
    p.add_argument("--submit", nargs=2, metavar=("ROLE_ID", "DESCRIPTION"),
                   help="submit one task to a role, then run")
    p.add_argument("--log-level", default="INFO")
    args = p.parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        sys.exit(0)


if __name__ == "__main__":
    main()

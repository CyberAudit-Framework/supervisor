"""Loads the configurable ROLES and their backup chains. Single place that knows
the topology — learned at runtime from config.yaml.

Model (generalized): config declares an arbitrary number of ROLES. Each role has
an ordered list of agents (priority 1 = primary, 2 = first backup, ...). Roles run
in parallel (collaboration); failover is INTERNAL to a role (a role's backup takes
over only that role's task). Any number of roles, any number of backups per role —
adding either is a YAML edit, never a source change.
"""
from __future__ import annotations

from typing import Optional

from storage.models import AgentConfig


class AgentRegistry:
    def __init__(self, roles: dict[str, list[AgentConfig]]) -> None:
        self._roles: dict[str, list[AgentConfig]] = {}
        self._agents: dict[str, AgentConfig] = {}
        self._by_pubkey: dict[str, AgentConfig] = {}
        seen_pub: dict[str, str] = {}
        for role_id, agents in roles.items():
            chain = sorted(agents, key=lambda a: (a.priority, a.id))
            self._roles[role_id] = chain
            for a in chain:
                if a.id in self._agents:
                    raise ValueError(f"duplicate agent id {a.id!r}")
                pk = a.buzz_pubkey.lower()
                if pk in seen_pub:
                    raise ValueError(
                        f"agents {seen_pub[pk]!r} and {a.id!r} share the same pubkey"
                    )
                seen_pub[pk] = a.id
                self._agents[a.id] = a
                self._by_pubkey[pk] = a

    @classmethod
    def from_config(cls, raw_roles: list[dict]) -> "AgentRegistry":
        if not raw_roles:
            raise ValueError("config.yaml: 'roles' list is empty")
        roles: dict[str, list[AgentConfig]] = {}
        for r in raw_roles:
            role_id = r["id"]
            if role_id in roles:
                raise ValueError(f"duplicate role id {role_id!r}")
            raw_agents = r.get("agents", [])
            if not raw_agents:
                raise ValueError(f"role {role_id!r}: 'agents' list is empty")
            roles[role_id] = [
                AgentConfig(
                    id=a["id"], buzz_name=a["buzz_name"], buzz_pubkey=a["buzz_pubkey"],
                    priority=int(a["priority"]), role_id=role_id,
                    enabled=bool(a.get("enabled", True)),
                )
                for a in raw_agents
            ]
        return cls(roles)

    # ---- roles ----------------------------------------------------------
    def role_ids(self) -> list[str]:
        return list(self._roles.keys())

    def chain(self, role_id: str) -> list[AgentConfig]:
        """Enabled agents of a role, ordered by priority. Length = number of
        enabled agents in the role (primary + however many backups)."""
        return [a for a in self._roles.get(role_id, []) if a.enabled]

    def primary(self, role_id: str) -> Optional[AgentConfig]:
        chain = self.chain(role_id)
        return chain[0] if chain else None

    def next_after(self, role_id: str, exhausted_ids: set[str],
                   busy_ids: Optional[set[str]] = None) -> Optional[AgentConfig]:
        """Next enabled agent in THIS role's chain that has not already failed the
        task and is not busy elsewhere. None => the role's chain is exhausted."""
        busy_ids = busy_ids or set()
        for a in self.chain(role_id):
            if a.id in exhausted_ids or a.id in busy_ids:
                continue
            return a
        return None

    # ---- identity -------------------------------------------------------
    def by_id(self, agent_id: str) -> Optional[AgentConfig]:
        return self._agents.get(agent_id)

    def resolve_sender(self, pubkey: str) -> Optional[AgentConfig]:
        """Map a signed Nostr pubkey to a configured agent — the ONLY trusted
        attribution. Unknown pubkey -> None (ignore the message)."""
        return self._by_pubkey.get((pubkey or "").lower())

    def validate_envelope_sender(self, pubkey: str,
                                 claimed_agent_id: Optional[str]) -> Optional[AgentConfig]:
        """Reject spoofing: the body's agent_id must match the signed pubkey.
        Returns the real agent, or None if the message should be dropped."""
        real = self.resolve_sender(pubkey)
        if real is None:
            return None
        if claimed_agent_id is not None and claimed_agent_id != real.id:
            return None
        return real

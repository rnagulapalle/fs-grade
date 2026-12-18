"""Cluster health check and audit utility."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .transport import http_json_request


@dataclass
class AuditReport:
    ok: bool
    leader_id: str | None = None
    term: int = 0
    reachable_nodes: int = 0
    total_endpoints: int = 0
    nodes: list[dict[str, Any]] = field(default_factory=list)
    divergent_nodes: list[str] = field(default_factory=list)
    corrupted_nodes: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "leader_id": self.leader_id,
            "term": self.term,
            "reachable_nodes": self.reachable_nodes,
            "total_endpoints": self.total_endpoints,
            "nodes": list(self.nodes),
            "divergent_nodes": list(self.divergent_nodes),
            "corrupted_nodes": list(self.corrupted_nodes),
            "errors": list(self.errors),
        }


def audit_cluster(
    endpoints: list[str],
    *,
    data_dirs: list[str | Path] | None = None,
    timeout: float = 1.5,
) -> AuditReport:
    """Check cluster availability by polling status endpoints."""
    _ = data_dirs
    clean_eps = [ep.rstrip("/") for ep in endpoints if ep.strip()]
    nodes_info: list[dict[str, Any]] = []
    leader_id: str | None = None
    term = 0
    reachable = 0

    for ep in clean_eps:
        try:
            st, data = http_json_request(ep, "GET", "/v1/status", timeout=timeout)
            if st == 200:
                reachable += 1
                info = dict(data)
                info["endpoint"] = ep
                info["reachable"] = True
                nodes_info.append(info)
                if data.get("role") == "leader":
                    leader_id = str(data.get("node_id", ep))
                    term = max(term, int(data.get("term", 0)))
        except Exception as exc:
            nodes_info.append({"endpoint": ep, "reachable": False, "error": str(exc)})

    errors = [] if leader_id is not None else ["no leader responded on /v1/status"]
    return AuditReport(
        ok=leader_id is not None,
        leader_id=leader_id,
        term=term,
        reachable_nodes=reachable,
        total_endpoints=len(clean_eps),
        nodes=nodes_info,
        errors=errors,
    )

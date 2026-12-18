"""Cluster consistency and on-disk storage integrity auditor."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .storage import verify_node_storage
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
    """Verify cluster leader consensus, committed state convergence, and on-disk CRC32 integrity."""
    clean_eps = [ep.rstrip("/") for ep in endpoints if ep.strip()]
    nodes_info: list[dict[str, Any]] = []
    errors: list[str] = []
    divergent: list[str] = []
    corrupted: list[str] = []

    leaders_by_term: dict[int, list[str]] = {}
    reachable_states: list[dict[str, Any]] = []

    for ep in clean_eps:
        try:
            st_status, status_data = http_json_request(ep, "GET", "/v1/status", timeout=timeout)
            st_state, state_data = http_json_request(ep, "GET", "/v1/state", timeout=timeout)
        except Exception as exc:
            nodes_info.append({"endpoint": ep, "reachable": False, "error": str(exc)})
            continue

        if st_status != 200 or st_state != 200:
            nodes_info.append(
                {
                    "endpoint": ep,
                    "reachable": False,
                    "error": f"status_code={st_status} state_code={st_state}",
                }
            )
            continue

        nid = str(status_data.get("node_id", ep))
        role = str(status_data.get("role", "unknown"))
        term = int(status_data.get("term", 0))
        info = {
            "endpoint": ep,
            "node_id": nid,
            "reachable": True,
            "role": role,
            "term": term,
            "commit_index": int(status_data.get("commit_index", 0)),
            "last_applied": int(status_data.get("last_applied", 0)),
            "snapshot_index": int(status_data.get("snapshot_index", 0)),
            "state_digest": str(state_data.get("state_digest", status_data.get("state_digest", ""))),
            "kv": state_data.get("kv", {}),
        }
        nodes_info.append(info)
        reachable_states.append(info)
        if role == "leader":
            leaders_by_term.setdefault(term, []).append(nid)

    total = len(clean_eps)
    quorum = total // 2 + 1 if total > 0 else 1

    if len(reachable_states) < quorum:
        errors.append(f"insufficient reachable nodes: {len(reachable_states)}/{total} (need {quorum})")

    # Check election safety: at most 1 leader per term
    for term_val, lnodes in sorted(leaders_by_term.items()):
        if len(lnodes) > 1:
            errors.append(f"multiple leaders in term {term_val}: {lnodes}")

    max_term = max((n["term"] for n in reachable_states), default=0)
    highest_leaders = leaders_by_term.get(max_term, [])
    leader_id: str | None = highest_leaders[0] if len(highest_leaders) == 1 else None
    if leader_id is None:
        errors.append(f"no unique leader in highest term {max_term} (leaders_by_term={leaders_by_term})")

    # Cross-node state consistency check
    leader_rec = next((n for n in reachable_states if n["node_id"] == leader_id), None)
    if leader_rec is not None:
        ref_digest = leader_rec["state_digest"]
        ref_applied = leader_rec["last_applied"]
        ref_kv = leader_rec["kv"]
        for node in reachable_states:
            if node["node_id"] == leader_id:
                continue
            if node["last_applied"] == ref_applied:
                if node["state_digest"] != ref_digest or node["kv"] != ref_kv:
                    divergent.append(node["node_id"])
                    errors.append(
                        f"state divergence on {node['node_id']} at applied={ref_applied}: "
                        f"digest={node['state_digest']} != leader {ref_digest}"
                    )
            elif node["last_applied"] > ref_applied:
                divergent.append(node["node_id"])
                errors.append(
                    f"node {node['node_id']} last_applied={node['last_applied']} exceeds leader {ref_applied}"
                )
            elif node["last_applied"] < ref_applied and node["state_digest"] != ref_digest:
                divergent.append(node["node_id"])
                errors.append(
                    f"node {node['node_id']} lags/diverges at applied={node['last_applied']} vs leader {ref_applied}"
                )
    elif len(reachable_states) >= 2:
        digests = {n["state_digest"] for n in reachable_states}
        if len(digests) > 1:
            for n in reachable_states:
                divergent.append(n["node_id"])
            errors.append(f"state digests disagree across nodes: {sorted(digests)}")

    # On-disk WAL / snapshot / meta CRC32 verification
    if data_dirs:
        for d in data_dirs:
            dp = Path(d)
            ok_disk, disk_errs = verify_node_storage(dp)
            if not ok_disk:
                corrupted.append(dp.name)
                for derr in disk_errs:
                    errors.append(f"disk({dp.name}): {derr}")

    return AuditReport(
        ok=len(errors) == 0,
        leader_id=leader_id,
        term=max_term,
        reachable_nodes=len(reachable_states),
        total_endpoints=total,
        nodes=nodes_info,
        divergent_nodes=sorted(set(divergent)),
        corrupted_nodes=sorted(set(corrupted)),
        errors=errors,
    )

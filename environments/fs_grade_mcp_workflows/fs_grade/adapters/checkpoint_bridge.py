"""Bridge from FetchSandbox CheckpointPlan & run_checkpoint_plan receipts to fs-grade.

Allows existing FetchSandbox contracts (such as `interrupted_booking_contract.json`)
and their live execution receipts to be graded and qualified through the exact same
`fs-grade` kernel with zero duplicate assertion logic.
"""
from __future__ import annotations

from typing import Any

from ..kernel import GradeResult, grade
from ..schema import (
    SCHEMA_VERSION,
    ChannelSpec,
    CheckSpec,
    ContractSpec,
    ObservationEnvelope,
    RewardPolicy,
    StageSpec,
)


def _normalize_legacy_assertion(raw: dict[str, Any]) -> dict[str, Any]:
    """Translate FetchSandbox CheckpointPlan serialized assertions into fs-grade/0.1.

    In legacy FetchSandbox `spec.py`, `Assertion.to_dict()` serializes unset optional
    fields as `None` / `[]` / `False` / `repeat=1` (legacy `equals` was `str | None`,
    never JSON `null`). Strip those legacy unset defaults cleanly without weakening
    `fs-grade` core validation.
    """
    out = dict(raw)
    if "repeat" in out:
        if out["repeat"] != 1:
            raise ValueError(
                f"checkpoint_bridge only accepts legacy repeat==1, got {out['repeat']!r}"
            )
        del out["repeat"]
    for nullable_key in ("equals", "contains", "count", "set_equals"):
        if out.get(nullable_key) is None and nullable_key in out:
            del out[nullable_key]
    if out.get("absent") is False:
        del out["absent"]
    if out.get("stable_under_repeat") is False:
        del out["stable_under_repeat"]
    if out.get("select") == "":
        del out["select"]
    if "all_of" in out:
        if out["all_of"]:
            out["all_of"] = [_normalize_legacy_assertion(c) for c in out["all_of"]]
            # Legacy all_of dicts also emitted `"required": True` at parent level
            out.pop("required", None)
        else:
            del out["all_of"]
    if "where" in out:
        if out["where"]:
            out["where"] = [_normalize_legacy_assertion(c) for c in out["where"]]
        else:
            del out["where"]
    return out


def checkpoint_plan_to_contract(
    plan_doc: dict[str, Any],
    *,
    channel_name: str = "app_state",
    channel_kind: str = "http_snapshot",
    progress_guard_stages: set[str] | None = None,
) -> ContractSpec:
    """Convert a FetchSandbox CheckpointPlan JSON document into an fs-grade ContractSpec."""
    steps = plan_doc.get("steps") or []
    if not steps:
        raise ValueError("checkpoint plan has no steps")

    guard_set = set(progress_guard_stages or ())
    stages: list[StageSpec] = []
    checks: list[CheckSpec] = []
    prev_id: str | None = None

    for step in steps:
        sid = step["id"]
        stages.append(
            StageSpec(
                id=sid,
                action=step["action"],
                after=(prev_id,) if prev_id is not None else (),
                observe_channels=(channel_name,),
            )
        )
        checks.append(
            CheckSpec.from_dict(
                {
                    "id": f"chk_{sid}",
                    "stage": sid,
                    "channel": channel_name,
                    "kind": "progress_guard" if sid in guard_set else "invariant",
                    "weight": 1.0,
                    "required": True,
                    "assertion": _normalize_legacy_assertion(step["assertion"]),
                }
            )
        )
        prev_id = sid

    return ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": plan_doc["id"],
            "description": plan_doc["invariant"],
            "expected_values": dict(plan_doc.get("expected_values", {})),
            "channels": {
                channel_name: ChannelSpec(
                    kind=channel_kind,
                    read_only=True,
                ).to_dict()
            },
            "stages": [s.to_dict() for s in stages],
            "checks": [c.to_dict() for c in checks],
            "reward_policy": RewardPolicy(
                require_all_progress_guards=True,
                abstain_on_missing_required_channel=True,
                fail_overrides_partial_abstain=True,
            ).to_dict(),
        }
    )


def checkpoint_receipt_to_envelope(
    contract: ContractSpec,
    proof_receipt: dict[str, Any],
    *,
    run_id: str,
    channel_name: str = "app_state",
    seed: dict[str, Any] | None = None,
    harness_restored: bool = True,
) -> ObservationEnvelope:
    """Convert a FetchSandbox `run_checkpoint_plan` receipt dict into an ObservationEnvelope."""
    stage_results: dict[str, Any] = {}
    observations: dict[str, Any] = {}

    for cp in proof_receipt.get("checkpoints", []):
        sid = cp["id"]
        status = cp.get("status")
        executed = status != "not_run"
        stage_results[sid] = {
            "executed": executed,
            "error": None if executed else "checkpoint not_run",
        }
        observed = cp.get("observed")
        available = executed and isinstance(observed, dict)
        observations[sid] = {
            channel_name: {
                "available": available,
                "payload": observed if available else None,
                "error": None if available else cp.get("detail") or "observation unavailable",
            }
        }

    return ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "contract_sha256": contract.sha256,
            "stage_results": stage_results,
            "observations": observations,
            "claims": {},
            "seed": seed or {},
            "collector_meta": {
                "source": "fetchsandbox_checkpoint_receipt",
                "harness_restored": harness_restored,
                "source_manifest_sha256": proof_receipt.get("manifest_sha256"),
            },
        }
    )


def grade_checkpoint_receipt(
    plan_doc: dict[str, Any],
    proof_receipt: dict[str, Any],
    *,
    run_id: str = "checkpoint_run",
    channel_name: str = "app_state",
    channel_kind: str = "http_snapshot",
    progress_guard_stages: set[str] | None = None,
    seed: dict[str, Any] | None = None,
) -> tuple[ContractSpec, ObservationEnvelope, GradeResult]:
    """One-shot bridge: convert FetchSandbox plan + receipt and grade via fs-grade."""
    contract = checkpoint_plan_to_contract(
        plan_doc,
        channel_name=channel_name,
        channel_kind=channel_kind,
        progress_guard_stages=progress_guard_stages,
    )
    envelope = checkpoint_receipt_to_envelope(
        contract, proof_receipt, run_id=run_id, channel_name=channel_name, seed=seed
    )
    result = grade(contract, envelope)
    return contract, envelope, result

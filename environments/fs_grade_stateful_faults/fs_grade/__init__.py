"""fs-grade v0.1 — Pure deterministic verifier & qualification kernel.

Zero I/O, zero LLM calls, zero framework dependencies in the core kernel.
Unifies FetchSandbox's CheckpointPlan, ApplicationAssertion, ClaimCheck,
proof_gate, and probe_qualification into one domain-agnostic RL/eval standard.
"""
from __future__ import annotations

from .gate import (
    FIX_INCOMPLETE,
    HELD,
    INCONCLUSIVE,
    NOT_REPRODUCED,
    PROVEN,
    SELF_REPORTED,
    UNPROVEN_UNAVAILABLE,
    VIOLATED,
    classify_run,
    gate_verdict,
    self_reported_verdict,
)
from .kernel import ABSTAIN, FAIL, PASS, GradeResult, grade, rescore
from .metrics import RolloutOutcome, estimate_pass_at_k, summarize_rl_signal
from .qualify import (
    CERTIFIED,
    UNQUALIFIED,
    ControlRun,
    QualificationPolicy,
    QualificationReport,
    qualify_contract,
    qualify_probe_exits,
)
from .schema import (
    SCHEMA_VERSION,
    Assertion,
    ChannelSpec,
    CheckSpec,
    ClaimCheck,
    ContractSpec,
    MissingObservationError,
    ObservationEnvelope,
    RewardPolicy,
    StageSpec,
    canonical_json,
    canonical_sha256,
)
from .seeds import SeedSpec, derive_hidden_seed, derive_seed_suite

__all__ = [
    "ABSTAIN",
    "CERTIFIED",
    "FAIL",
    "FIX_INCOMPLETE",
    "HELD",
    "INCONCLUSIVE",
    "NOT_REPRODUCED",
    "PASS",
    "PROVEN",
    "SCHEMA_VERSION",
    "SELF_REPORTED",
    "UNPROVEN_UNAVAILABLE",
    "UNQUALIFIED",
    "VIOLATED",
    "Assertion",
    "ChannelSpec",
    "CheckSpec",
    "ClaimCheck",
    "ContractSpec",
    "ControlRun",
    "GradeResult",
    "MissingObservationError",
    "ObservationEnvelope",
    "QualificationPolicy",
    "QualificationReport",
    "RewardPolicy",
    "RolloutOutcome",
    "SeedSpec",
    "StageSpec",
    "canonical_json",
    "canonical_sha256",
    "classify_run",
    "derive_hidden_seed",
    "derive_seed_suite",
    "estimate_pass_at_k",
    "gate_verdict",
    "grade",
    "qualify_contract",
    "qualify_probe_exits",
    "rescore",
    "self_reported_verdict",
    "summarize_rl_signal",
]

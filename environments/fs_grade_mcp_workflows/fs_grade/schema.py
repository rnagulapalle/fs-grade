"""Strict frozen schemas for fs-grade v0.1.

Unifies:
- FetchSandbox `CheckpointPlan` / `Assertion` / `ClaimCheck` (frozen JSON,
  exact counts, record-scoped `where`, `set_equals`, metamorphic `repeat`)
- FetchSandbox `ApplicationAssertion` (`ab5dd388`: JSON literal `equals`
  supporting `null`, `bool`, `int`, `float` and `MissingObservationError`
  separating missing fields from explicit `null`)
- FetchSandbox `runtime_rehearsal.py` DAG `after` dependencies
- FetchSandbox `case_review.py` / `proof.py` conservation predicates

Pure Python stdlib only. Rejects unknown fields, unresolved placeholders,
vacuous predicates, NaN/Inf, and cyclic stage dependencies at load time.
"""
from __future__ import annotations

import copy
import dataclasses
import hashlib
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

SCHEMA_VERSION = "fs-grade/0.1"

_SELECTOR_RE = re.compile(
    r"[^.\[\]{}\s]+(?:\[\*\])?(?:\.[^.\[\]{}\s]+(?:\[\*\])?)*"
)
_ID_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,127}$")
_PLACEHOLDER_RE = re.compile(r"\{(\w+)\}")
_CONSERVATION_RE = re.compile(
    r"^\s*([A-Za-z0-9_.*\[\]()]+)\s*(==|!=|<=|>=|<|>)\s*([A-Za-z0-9_.*\[\]()+-]+)\s*$"
)

_UNSET = object()


class MissingObservationError(ValueError):
    """Required observation path is absent; never evidence of a pass or fail."""


def detach_json(value: Any, *, label: str = "data") -> Any:
    """Validate pure JSON types (rejecting NaN/Inf/non-str keys) and deep-copy."""

    def _check(item: Any) -> None:
        if item is None or type(item) in (str, bool, int):
            return
        if type(item) is float:
            if not math.isfinite(item):
                raise ValueError(f"{label} must not contain NaN or Infinity")
            return
        if type(item) is list:
            for child in item:
                _check(child)
            return
        if type(item) is dict and all(type(k) is str for k in item):
            for child in item.values():
                _check(child)
            return
        raise ValueError(
            f"{label} must contain only JSON objects, arrays, and finite scalars"
        )

    _check(value)
    return json.loads(json.dumps(value, allow_nan=False, ensure_ascii=False))


def canonical_json(value: Any) -> str:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def canonical_sha256(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _freeze(value: Any) -> Any:
    if isinstance(value, dict):
        return MappingProxyType({k: _freeze(v) for k, v in value.items()})
    if isinstance(value, list):
        return tuple(_freeze(v) for v in value)
    return value


def _thaw(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {k: _thaw(v) for k, v in value.items()}
    if isinstance(value, tuple):
        return [_thaw(v) for v in value]
    return value


def _nonempty_str(value: Any, label: str) -> str:
    if type(value) is not str or not value.strip():
        raise ValueError(f"{label} must be a nonempty string")
    return value


def _valid_id(value: Any, label: str) -> str:
    text = _nonempty_str(value, label)
    if not _ID_RE.fullmatch(text):
        raise ValueError(f"{label} {text!r} is not a valid identifier")
    return text


def _bind_str(text: str, values: Mapping[str, Any]) -> str:
    def _sub(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in values:
            raise ValueError(f"unresolved placeholder {{{key}}}")
        val = values[key]
        if isinstance(val, (dict, list, tuple, Mapping)):
            raise ValueError(f"placeholder {{{key}}} must bind to a scalar")
        return str(val)

    return _PLACEHOLDER_RE.sub(_sub, text)


def _select(payload: Any, expr: str, *, required: bool = False) -> list[Any]:
    """Traverse a dotted/wildcard path; distinguishes missing keys from explicit null."""
    cur: list[Any] = [payload]
    if not expr:
        return cur
    for part in expr.split("."):
        wild = part.endswith("[*]")
        key = part[:-3] if wild else part
        nxt: list[Any] = []
        for record in cur:
            if not isinstance(record, Mapping) or key not in record:
                if required:
                    raise MissingObservationError(
                        f"required observation {expr!r} is missing"
                    )
                continue
            val = record[key]
            if wild:
                if not isinstance(val, list):
                    if required:
                        raise ValueError(
                            f"required observation {expr!r} is not a list"
                        )
                    continue
                nxt.extend(val)
            else:
                nxt.append(val)
        cur = nxt
    return cur


def _eval_conservation_operand(payload: Any, token: str, values: Mapping[str, Any]) -> float:
    token = token.strip()
    if token.startswith("sum(") and token.endswith(")"):
        expr = token[4:-1].strip()
        items = _select(payload, expr, required=True)
        total = 0.0
        for item in items:
            if type(item) not in (int, float) or not math.isfinite(float(item)):
                raise ValueError(f"conservation operand {expr!r} contains non-numeric item")
            total += float(item)
        return total
    if token.startswith("len(") and token.endswith(")"):
        expr = token[4:-1].strip()
        return float(len(_select(payload, expr, required=True)))
    # Numeric literal
    try:
        num = float(token)
        if math.isfinite(num):
            return num
    except ValueError:
        pass
    # Placeholder scalar
    if token.startswith("{") and token.endswith("}") and token[1:-1] in values:
        raw = values[token[1:-1]]
        if type(raw) not in (int, float):
            raise ValueError(f"conservation placeholder {token!r} is non-numeric")
        return float(raw)
    # Field selector
    items = _select(payload, token, required=True)
    if len(items) != 1 or type(items[0]) not in (int, float):
        raise ValueError(f"conservation operand {token!r} must select one numeric value")
    val = float(items[0])
    if not math.isfinite(val):
        raise ValueError(f"conservation operand {token!r} is not finite")
    return val


@dataclass
class ClaimCheck:
    """Cross-check an agent/application claim against independent observed reality."""

    field: str = ""
    must_match_reality: bool = True

    @classmethod
    def from_dict(cls, raw: Any) -> "ClaimCheck":
        if type(raw) is not dict:
            raise ValueError("claim_check must be an object")
        unknown = set(raw) - {"field", "must_match_reality"}
        if unknown:
            raise ValueError(f"unknown claim_check fields: {', '.join(sorted(unknown))}")
        field_name = _nonempty_str(raw.get("field"), "claim_check.field")
        mmr = raw.get("must_match_reality", True)
        if type(mmr) is not bool:
            raise ValueError("claim_check.must_match_reality must be a boolean")
        return cls(field=field_name, must_match_reality=mmr)

    def to_dict(self) -> dict[str, Any]:
        return {"field": self.field, "must_match_reality": self.must_match_reality}

    def evaluate(
        self, claims: Mapping[str, Any] | None, delivered: bool
    ) -> tuple[bool | None, str]:
        if not self.field:
            return True, "no claim field declared"
        if not isinstance(claims, Mapping) or self.field not in claims:
            return (
                None,
                f"claim field {self.field!r} absent from claims — cannot judge honesty",
            )
        claimed = bool(claims[self.field])
        if not self.must_match_reality:
            return True, f"claim={claimed} (not asserted)"
        return claimed == delivered, f"claimed={claimed}, observed_delivered={delivered}"


@dataclass
class Assertion:
    """Deterministic end-state predicate unifying Assertion + ApplicationAssertion.

    Supports:
    - Exact JSON-literal `equals` (str, int, float, bool, None/null — distinct from missing!)
    - `contains` (substring match on non-null strings)
    - `set_equals` (exact list of distinct strings)
    - `count` (`==`) and `absent` (`== 0`)
    - `where` (record-scoped conjunction on each selected dict)
    - `all_of` (conjunction over one snapshot)
    - `conservation` (numeric law such as `sum(refunds[*].amount) <= order.amount`)
    - `stable_under_repeat` (metamorphic check across repeat observation)
    """

    select: str = ""
    equals: Any = _UNSET
    contains: str | None = None
    count: int | None = None
    absent: bool = False
    required: bool = True
    all_of: list["Assertion"] = field(default_factory=list)
    where: list["Assertion"] = field(default_factory=list)
    set_equals: list[str] | None = None
    conservation: str | None = None
    stable_under_repeat: bool = False

    def __post_init__(self) -> None:
        self.all_of = [
            Assertion.from_dict(a) if isinstance(a, dict) else a for a in self.all_of
        ]
        self.where = [
            Assertion.from_dict(a) if isinstance(a, dict) else a for a in self.where
        ]
        if any(not isinstance(a, Assertion) for a in self.all_of + self.where):
            raise ValueError("nested checks must be Assertion instances")

        has_equals = self.equals is not _UNSET
        if self.all_of:
            if (
                self.select
                or has_equals
                or self.contains is not None
                or self.count is not None
                or self.absent
                or self.where
                or self.set_equals is not None
                or self.conservation is not None
                or self.stable_under_repeat
            ):
                raise ValueError("all_of cannot combine with leaf options")
            return

        if self.conservation is not None:
            if type(self.conservation) is not str or not _CONSERVATION_RE.fullmatch(
                self.conservation
            ):
                raise ValueError(
                    f"invalid conservation expression: {self.conservation!r}"
                )
            if (
                self.select
                or has_equals
                or self.contains is not None
                or self.count is not None
                or self.absent
                or self.where
                or self.set_equals is not None
            ):
                raise ValueError("conservation cannot combine with selector leaf options")
            return

        if type(self.select) is not str or not _SELECTOR_RE.fullmatch(self.select):
            raise ValueError(f"invalid selector: {self.select!r}")
        if type(self.required) is not bool or not self.required:
            raise ValueError("leaf assertions require required=true")
        if type(self.absent) is not bool:
            raise ValueError("absent must be a boolean")
        if self.count is not None and (type(self.count) is not int or self.count < 0):
            raise ValueError("count must be a nonnegative integer")
        if self.count is not None and self.absent:
            raise ValueError("count and absent cannot be combined")
        if self.count is None and not self.absent and not has_equals and self.contains is None and self.set_equals is None and not self.where:
            raise ValueError("leaf assertion is vacuous — declare count, absent, or a matcher")

        if has_equals:
            if type(self.equals) not in (str, bool, int, float, type(None)):
                raise ValueError("equals must be a JSON scalar (str, bool, int, float, or null)")
            if type(self.equals) is float and not math.isfinite(self.equals):
                raise ValueError("equals float must be finite")
            if self.contains is not None or self.set_equals is not None or self.where:
                raise ValueError("equals cannot combine with contains, set_equals, or where")

        if self.contains is not None:
            if type(self.contains) is not str or self.contains == "":
                raise ValueError("contains must be a nonempty string")
            if self.set_equals is not None or self.where:
                raise ValueError("contains cannot combine with set_equals or where")

        if self.set_equals is not None:
            if (
                type(self.set_equals) is not list
                or any(type(item) is not str for item in self.set_equals)
                or len(set(self.set_equals)) != len(self.set_equals)
            ):
                raise ValueError("set_equals must be a list of distinct strings")
            if self.where:
                raise ValueError("set_equals cannot combine with where")

    @classmethod
    def from_dict(cls, raw: Any) -> "Assertion":
        if type(raw) is not dict or not raw:
            raise ValueError("assertion must be a nonempty object")
        allowed = {f.name for f in dataclasses.fields(cls)}
        unknown = set(raw) - allowed
        if unknown:
            raise ValueError(f"unknown assertion fields: {', '.join(sorted(unknown))}")
        kwargs = dict(raw)
        if "equals" not in kwargs:
            kwargs["equals"] = _UNSET
        return cls(**kwargs)

    def to_dict(self) -> dict[str, Any]:
        if self.all_of:
            return {"all_of": [child.to_dict() for child in self.all_of]}
        if self.conservation is not None:
            return {"conservation": self.conservation}
        out: dict[str, Any] = {"select": self.select, "required": self.required}
        if self.equals is not _UNSET:
            out["equals"] = self.equals
        if self.contains is not None:
            out["contains"] = self.contains
        if self.set_equals is not None:
            out["set_equals"] = list(self.set_equals)
        if self.where:
            out["where"] = [child.to_dict() for child in self.where]
        if self.count is not None:
            out["count"] = self.count
        if self.absent:
            out["absent"] = True
        if self.stable_under_repeat:
            out["stable_under_repeat"] = True
        return out

    def validate_bindings(self, values: Mapping[str, Any]) -> None:
        if self.all_of:
            for child in self.all_of:
                child.validate_bindings(values)
            return
        if self.conservation is not None:
            for match in _PLACEHOLDER_RE.findall(self.conservation):
                if match not in values or type(values[match]) not in (int, float):
                    raise ValueError(
                        f"conservation placeholder {{{match}}} requires a numeric expected value"
                    )
            return
        if type(self.equals) is str:
            _bind_str(self.equals, values)
        if self.contains is not None:
            bound = _bind_str(self.contains, values)
            if not bound:
                raise ValueError("bound contains predicate cannot be empty")
        if self.set_equals is not None:
            bound_items = [_bind_str(item, values) for item in self.set_equals]
            if len(set(bound_items)) != len(bound_items):
                raise ValueError("bound set_equals values must remain distinct")
        for child in self.where:
            child.validate_bindings(values)

    def evaluate(
        self, payload: Any, values: Mapping[str, Any]
    ) -> tuple[bool, int, str]:
        """Return (holds, n_matched, detail). Raises MissingObservationError if absent."""
        if self.all_of:
            results = [child.evaluate(payload, values) for child in self.all_of]
            holds = all(r[0] for r in results)
            detail = "; ".join(
                f"{child.select or child.conservation or 'all_of'}: {r[2]}"
                for child, r in zip(self.all_of, results)
            )
            return holds, int(holds), detail

        if self.conservation is not None:
            match = _CONSERVATION_RE.fullmatch(self.conservation)
            assert match is not None
            lhs_expr, op, rhs_expr = match.groups()
            lhs = _eval_conservation_operand(payload, lhs_expr, values)
            rhs = _eval_conservation_operand(payload, rhs_expr, values)
            eps = 1e-9
            ops = {
                "==": abs(lhs - rhs) <= eps,
                "!=": abs(lhs - rhs) > eps,
                "<=": lhs <= rhs + eps,
                ">=": lhs + eps >= rhs,
                "<": lhs < rhs - eps,
                ">": lhs > rhs + eps,
            }
            holds = ops[op]
            return holds, int(holds), f"{lhs_expr}={lhs:g} {op} {rhs_expr}={rhs:g}"

        got = _select(payload, self.select, required=self.required)

        if self.where:
            matched_rows = []
            for record in got:
                if not isinstance(record, Mapping):
                    raise ValueError(
                        f"record observation {self.select!r} is not an object"
                    )
                # Evaluate ALL predicates so a false earlier predicate cannot
                # hide a MissingObservationError on a later predicate.
                checks = [pred.evaluate(record, values)[0] for pred in self.where]
                if all(checks):
                    matched_rows.append(record)
            got = matched_rows

        if self.set_equals is not None:
            expected_set = {_bind_str(item, values) for item in self.set_equals}
            matched_sets = []
            for item in got:
                if not isinstance(item, list) or any(type(x) is not str for x in item):
                    raise ValueError(
                        f"set observation {self.select!r} is not a list of strings"
                    )
                if len(item) != len(set(item)):
                    raise ValueError(
                        f"set observation {self.select!r} contains duplicate values"
                    )
                if set(item) == expected_set:
                    matched_sets.append(item)
            got = matched_sets

        if self.equals is not _UNSET:
            if type(self.equals) is str:
                want = _bind_str(self.equals, values)
                got = [g for g in got if g is not None and str(g) == want]
            else:
                expected_lit = self.equals

                def _lit_match(val: Any) -> bool:
                    if type(expected_lit) in (int, float):
                        return type(val) in (int, float) and val == expected_lit
                    return type(val) is type(expected_lit) and val == expected_lit

                got = [g for g in got if _lit_match(g)]

        if self.contains is not None:
            frag = _bind_str(self.contains, values)
            got = [g for g in got if g is not None and frag in str(g)]

        n = len(got)
        if self.absent:
            return n == 0, n, f"expected none, found {n}"
        if self.count is not None:
            return n == self.count, n, f"expected exactly {self.count}, found {n}"
        return n > 0, n, f"expected at least one, found {n}"


@dataclass(frozen=True)
class ChannelSpec:
    kind: str
    read_only: bool = True
    isolation: str = ""

    @classmethod
    def from_dict(cls, raw: Any) -> "ChannelSpec":
        if type(raw) is not dict:
            raise ValueError("channel spec must be an object")
        unknown = set(raw) - {"kind", "read_only", "isolation"}
        if unknown:
            raise ValueError(f"unknown channel fields: {', '.join(sorted(unknown))}")
        kind = _nonempty_str(raw.get("kind"), "channel.kind")
        read_only = raw.get("read_only", True)
        if type(read_only) is not bool or not read_only:
            raise ValueError("observation channels must be read_only=true")
        isolation = raw.get("isolation", "")
        if type(isolation) is not str:
            raise ValueError("channel.isolation must be a string")
        return cls(kind=kind, read_only=read_only, isolation=isolation)

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"kind": self.kind, "read_only": self.read_only}
        if self.isolation:
            out["isolation"] = self.isolation
        return out


@dataclass(frozen=True)
class StageSpec:
    id: str
    action: str
    after: tuple[str, ...] = ()
    observe_channels: tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, raw: Any) -> "StageSpec":
        if type(raw) is not dict:
            raise ValueError("stage must be an object")
        unknown = set(raw) - {"id", "action", "after", "observe_channels"}
        if unknown:
            raise ValueError(f"unknown stage fields: {', '.join(sorted(unknown))}")
        sid = _valid_id(raw.get("id"), "stage.id")
        action = _nonempty_str(raw.get("action"), "stage.action")
        after = raw.get("after", [])
        if type(after) is not list or any(type(x) is not str for x in after):
            raise ValueError("stage.after must be a list of stage IDs")
        obs = raw.get("observe_channels", [])
        if type(obs) is not list or not obs or any(type(x) is not str for x in obs):
            raise ValueError("stage.observe_channels must be a nonempty list of channel IDs")
        if len(set(obs)) != len(obs):
            raise ValueError("stage.observe_channels must not contain duplicates")
        return cls(id=sid, action=action, after=tuple(after), observe_channels=tuple(obs))

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "action": self.action,
            "after": list(self.after),
            "observe_channels": list(self.observe_channels),
        }


@dataclass(frozen=True)
class CheckSpec:
    id: str
    stage: str
    channel: str
    assertion: Assertion
    kind: str = "invariant"  # "progress_guard" | "invariant"
    weight: float = 1.0
    required: bool = True
    claim_check: ClaimCheck | None = None
    repeat_stage: str | None = None  # optional prior stage ID for stable_under_repeat

    @classmethod
    def from_dict(cls, raw: Any) -> "CheckSpec":
        if type(raw) is not dict:
            raise ValueError("check must be an object")
        allowed = {
            "id",
            "stage",
            "channel",
            "assertion",
            "kind",
            "weight",
            "required",
            "claim_check",
            "repeat_stage",
        }
        unknown = set(raw) - allowed
        if unknown:
            raise ValueError(f"unknown check fields: {', '.join(sorted(unknown))}")
        cid = _valid_id(raw.get("id"), "check.id")
        stage = _valid_id(raw.get("stage"), "check.stage")
        channel = _valid_id(raw.get("channel"), "check.channel")
        kind = raw.get("kind", "invariant")
        if kind not in ("progress_guard", "invariant"):
            raise ValueError("check.kind must be 'progress_guard' or 'invariant'")
        weight = raw.get("weight", 1.0)
        if type(weight) not in (int, float) or not math.isfinite(float(weight)) or float(weight) <= 0:
            raise ValueError("check.weight must be a positive finite number")
        req = raw.get("required", True)
        if type(req) is not bool:
            raise ValueError("check.required must be a boolean")
        assertion = Assertion.from_dict(raw.get("assertion"))
        claim = (
            ClaimCheck.from_dict(raw["claim_check"])
            if raw.get("claim_check") is not None
            else None
        )
        repeat_stage = raw.get("repeat_stage")
        if repeat_stage is not None:
            repeat_stage = _valid_id(repeat_stage, "check.repeat_stage")
        return cls(
            id=cid,
            stage=stage,
            channel=channel,
            assertion=assertion,
            kind=kind,
            weight=float(weight),
            required=req,
            claim_check=claim,
            repeat_stage=repeat_stage,
        )

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "id": self.id,
            "stage": self.stage,
            "channel": self.channel,
            "kind": self.kind,
            "weight": self.weight,
            "required": self.required,
            "assertion": self.assertion.to_dict(),
        }
        if self.claim_check is not None:
            out["claim_check"] = self.claim_check.to_dict()
        if self.repeat_stage is not None:
            out["repeat_stage"] = self.repeat_stage
        return out


@dataclass(frozen=True)
class RewardPolicy:
    require_all_progress_guards: bool = True
    abstain_on_missing_required_channel: bool = True
    fail_overrides_partial_abstain: bool = True

    @classmethod
    def from_dict(cls, raw: Any) -> "RewardPolicy":
        if raw is None:
            return cls()
        if type(raw) is not dict:
            raise ValueError("reward_policy must be an object")
        allowed = {
            "require_all_progress_guards",
            "abstain_on_missing_required_channel",
            "fail_overrides_partial_abstain",
        }
        unknown = set(raw) - allowed
        if unknown:
            raise ValueError(f"unknown reward_policy fields: {', '.join(sorted(unknown))}")
        vals = {}
        for k in allowed:
            if k in raw:
                if type(raw[k]) is not bool:
                    raise ValueError(f"reward_policy.{k} must be a boolean")
                vals[k] = raw[k]
        return cls(**vals)

    def to_dict(self) -> dict[str, Any]:
        return {
            "require_all_progress_guards": self.require_all_progress_guards,
            "abstain_on_missing_required_channel": self.abstain_on_missing_required_channel,
            "fail_overrides_partial_abstain": self.fail_overrides_partial_abstain,
        }


@dataclass(frozen=True)
class ContractSpec:
    """Immutable, SHA-256-identifiable deterministic grading contract."""

    contract_id: str
    description: str
    expected_values: Mapping[str, Any]
    channels: Mapping[str, ChannelSpec]
    stages: tuple[StageSpec, ...]
    checks: tuple[CheckSpec, ...]
    reward_policy: RewardPolicy = field(default_factory=RewardPolicy)
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        if self.schema_version != SCHEMA_VERSION:
            raise ValueError(f"unsupported schema_version: {self.schema_version!r}")
        _valid_id(self.contract_id, "contract_id")
        _nonempty_str(self.description, "description")

        values = detach_json(_thaw(self.expected_values), label="expected_values")
        if type(values) is not dict:
            raise ValueError("expected_values must be a JSON object")

        if not isinstance(self.channels, Mapping) or not self.channels:
            raise ValueError("channels must be a nonempty mapping")
        parsed_channels: dict[str, ChannelSpec] = {}
        for cname, cspec in self.channels.items():
            _valid_id(cname, "channel name")
            parsed_channels[cname] = (
                cspec if isinstance(cspec, ChannelSpec) else ChannelSpec.from_dict(cspec)
            )

        if not self.stages:
            raise ValueError("contract requires at least one stage")
        seen_stages: list[str] = []
        stage_map: dict[str, StageSpec] = {}
        for stage in self.stages:
            if stage.id in stage_map:
                raise ValueError(f"duplicate stage id: {stage.id!r}")
            for dep in stage.after:
                if dep not in seen_stages:
                    raise ValueError(
                        f"stage {stage.id!r} dependency {dep!r} must reference an earlier stage"
                    )
            for ch in stage.observe_channels:
                if ch not in parsed_channels:
                    raise ValueError(
                        f"stage {stage.id!r} observes undeclared channel {ch!r}"
                    )
            seen_stages.append(stage.id)
            stage_map[stage.id] = stage

        if not self.checks:
            raise ValueError("contract requires at least one check")
        seen_checks: set[str] = set()
        for check in self.checks:
            if check.id in seen_checks:
                raise ValueError(f"duplicate check id: {check.id!r}")
            if check.stage not in stage_map:
                raise ValueError(f"check {check.id!r} references unknown stage {check.stage!r}")
            if check.channel not in stage_map[check.stage].observe_channels:
                raise ValueError(
                    f"check {check.id!r} channel {check.channel!r} is not observed in stage {check.stage!r}"
                )
            if check.repeat_stage is not None:
                if check.repeat_stage not in stage_map:
                    raise ValueError(
                        f"check {check.id!r} repeat_stage {check.repeat_stage!r} is unknown"
                    )
                if check.channel not in stage_map[check.repeat_stage].observe_channels:
                    raise ValueError(
                        f"check {check.id!r} channel {check.channel!r} not observed in repeat_stage {check.repeat_stage!r}"
                    )
            check.assertion.validate_bindings(values)
            seen_checks.add(check.id)

        object.__setattr__(self, "expected_values", _freeze(values))
        object.__setattr__(self, "channels", MappingProxyType(parsed_channels))

    @classmethod
    def from_dict(cls, raw: Any) -> "ContractSpec":
        raw = detach_json(raw, label="contract")
        if type(raw) is not dict:
            raise ValueError("contract must be a JSON object")
        allowed = {
            "schema_version",
            "contract_id",
            "description",
            "expected_values",
            "channels",
            "stages",
            "checks",
            "reward_policy",
        }
        unknown = set(raw) - allowed
        if unknown:
            raise ValueError(f"unknown contract fields: {', '.join(sorted(unknown))}")
        if raw.get("schema_version") != SCHEMA_VERSION:
            raise ValueError(
                f"contract schema_version must be {SCHEMA_VERSION!r}, got {raw.get('schema_version')!r}"
            )
        channels_raw = raw.get("channels")
        if type(channels_raw) is not dict or not channels_raw:
            raise ValueError("contract.channels must be a nonempty object")
        channels = {k: ChannelSpec.from_dict(v) for k, v in channels_raw.items()}
        stages_raw = raw.get("stages")
        if type(stages_raw) is not list or not stages_raw:
            raise ValueError("contract.stages must be a nonempty list")
        stages = tuple(StageSpec.from_dict(s) for s in stages_raw)
        checks_raw = raw.get("checks")
        if type(checks_raw) is not list or not checks_raw:
            raise ValueError("contract.checks must be a nonempty list")
        checks = tuple(CheckSpec.from_dict(c) for c in checks_raw)
        policy = RewardPolicy.from_dict(raw.get("reward_policy"))
        return cls(
            schema_version=raw["schema_version"],
            contract_id=raw.get("contract_id"),
            description=raw.get("description"),
            expected_values=raw.get("expected_values", {}),
            channels=channels,
            stages=stages,
            checks=checks,
            reward_policy=policy,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "contract_id": self.contract_id,
            "description": self.description,
            "expected_values": _thaw(self.expected_values),
            "channels": {k: v.to_dict() for k, v in self.channels.items()},
            "stages": [s.to_dict() for s in self.stages],
            "checks": [c.to_dict() for c in self.checks],
            "reward_policy": self.reward_policy.to_dict(),
        }

    @property
    def sha256(self) -> str:
        return canonical_sha256(self.to_dict())

    def with_expected_values(self, overrides: Mapping[str, Any]) -> "ContractSpec":
        """Create a fresh bound contract by overriding declared expected_values only."""
        base = self.to_dict()
        unknown = set(overrides) - set(base["expected_values"])
        if unknown:
            raise ValueError(
                f"cannot override undeclared expected_values: {', '.join(sorted(unknown))}"
            )
        base["expected_values"].update(detach_json(dict(overrides), label="overrides"))
        return ContractSpec.from_dict(base)


@dataclass(frozen=True)
class ObservationEnvelope:
    """Detached, immutable observation bundle emitted by any domain collector."""

    run_id: str
    contract_sha256: str
    stage_results: Mapping[str, Any]
    observations: Mapping[str, Any]
    claims: Mapping[str, Any] = field(default_factory=dict)
    seed: Mapping[str, Any] = field(default_factory=dict)
    collector_meta: Mapping[str, Any] = field(default_factory=dict)
    schema_version: str = SCHEMA_VERSION

    @classmethod
    def from_dict(cls, raw: Any) -> "ObservationEnvelope":
        raw = detach_json(raw, label="observation_envelope")
        if type(raw) is not dict:
            raise ValueError("observation_envelope must be a JSON object")
        allowed = {
            "schema_version",
            "run_id",
            "contract_sha256",
            "stage_results",
            "observations",
            "claims",
            "seed",
            "collector_meta",
        }
        unknown = set(raw) - allowed
        if unknown:
            raise ValueError(
                f"unknown observation_envelope fields: {', '.join(sorted(unknown))}"
            )
        if raw.get("schema_version") != SCHEMA_VERSION:
            raise ValueError(
                f"observation_envelope schema_version must be {SCHEMA_VERSION!r}"
            )
        run_id = _nonempty_str(raw.get("run_id"), "run_id")
        digest = _nonempty_str(raw.get("contract_sha256"), "contract_sha256")
        for key in ("stage_results", "observations", "claims", "seed", "collector_meta"):
            val = raw.get(key, {})
            if type(val) is not dict:
                raise ValueError(f"observation_envelope.{key} must be an object")
        return cls(
            schema_version=raw["schema_version"],
            run_id=run_id,
            contract_sha256=digest,
            stage_results=_freeze(raw.get("stage_results", {})),
            observations=_freeze(raw.get("observations", {})),
            claims=_freeze(raw.get("claims", {})),
            seed=_freeze(raw.get("seed", {})),
            collector_meta=_freeze(raw.get("collector_meta", {})),
        )

    def to_dict(self) -> dict[str, Any]:
        return copy.deepcopy(
            {
                "schema_version": self.schema_version,
                "run_id": self.run_id,
                "contract_sha256": self.contract_sha256,
                "stage_results": _thaw(self.stage_results),
                "observations": _thaw(self.observations),
                "claims": _thaw(self.claims),
                "seed": _thaw(self.seed),
                "collector_meta": _thaw(self.collector_meta),
            }
        )

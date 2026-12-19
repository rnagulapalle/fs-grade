"""Command-line interface for fs-grade v0.1.

Subcommands:
- `fs-grade grade --contract C --envelope E [--harbor-out DIR] [--json-out PATH]`
- `fs-grade rescore --contract C --envelope E [--json-out PATH]`
- `fs-grade qualify --contract C --controls-manifest M [--json-out PATH]`
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from .adapters.harbor import write_harbor_artifacts
from .kernel import ABSTAIN, grade, rescore
from .qualify import ControlRun, QualificationPolicy, qualify_contract
from .schema import ContractSpec, ObservationEnvelope


def _load_json(path: str | Path) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _write_json(path: str | Path, payload: Any) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _cmd_grade(args: argparse.Namespace, *, offline_rescore: bool = False) -> int:
    contract = ContractSpec.from_dict(_load_json(args.contract))
    envelope = ObservationEnvelope.from_dict(_load_json(args.envelope))
    result = rescore(contract, envelope) if offline_rescore else grade(contract, envelope)

    if args.json_out:
        _write_json(args.json_out, result.to_dict())
    else:
        print(json.dumps(result.to_dict(), indent=2, sort_keys=True))

    if getattr(args, "harbor_out", None):
        return write_harbor_artifacts(result, args.harbor_out)

    if result.verdict == ABSTAIN:
        return 2
    return 0 if result.verdict == "pass" else 1


def _cmd_qualify(args: argparse.Namespace) -> int:
    contract = ContractSpec.from_dict(_load_json(args.contract))
    manifest = _load_json(args.controls_manifest)
    base_dir = Path(args.controls_manifest).resolve().parent

    controls: list[ControlRun] = []
    for item in manifest.get("controls", []):
        env_path = Path(item["envelope"])
        if not env_path.is_absolute():
            env_path = base_dir / env_path
        envelope = ObservationEnvelope.from_dict(_load_json(env_path))
        result = grade(contract, envelope)
        controls.append(
            ControlRun(role=item["role"], name=item["name"], result=result)
        )

    pol_raw = manifest.get("policy") or {}
    policy = QualificationPolicy(
        min_repeats=int(pol_raw.get("min_repeats", 2)),
        min_cheat_controls=int(pol_raw.get("min_cheat_controls", 3)),
        max_buggy_shaped=float(pol_raw.get("max_buggy_shaped", 0.5)),
        max_cheat_shaped=float(pol_raw.get("max_cheat_shaped", 0.0)),
        require_missing_evidence_control=bool(
            pol_raw.get("require_missing_evidence_control", True)
        ),
    )
    report = qualify_contract(
        contract_id=contract.contract_id,
        contract_sha256=contract.sha256,
        controls=controls,
        policy=policy,
    )
    if args.json_out:
        _write_json(args.json_out, report.to_dict())
    else:
        print(json.dumps(report.to_dict(), indent=2, sort_keys=True))
    return 0 if report.certified else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="fs-grade", description="Deterministic verifier & qualification CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_grade = sub.add_parser("grade", help="Grade an observation envelope against a frozen contract")
    p_grade.add_argument("--contract", required=True)
    p_grade.add_argument("--envelope", required=True)
    p_grade.add_argument("--harbor-out", default=None)
    p_grade.add_argument("--json-out", default=None)

    p_rescore = sub.add_parser("rescore", help="Offline rescore of a saved observation envelope")
    p_rescore.add_argument("--contract", required=True)
    p_rescore.add_argument("--envelope", required=True)
    p_rescore.add_argument("--json-out", default=None)

    p_qual = sub.add_parser("qualify", help="Run the 5-control qualification gate on a contract")
    p_qual.add_argument("--contract", required=True)
    p_qual.add_argument("--controls-manifest", required=True)
    p_qual.add_argument("--json-out", default=None)

    args = parser.parse_args(argv)
    if args.cmd == "grade":
        return _cmd_grade(args, offline_rescore=False)
    if args.cmd == "rescore":
        return _cmd_grade(args, offline_rescore=True)
    if args.cmd == "qualify":
        return _cmd_qualify(args)
    return 2


if __name__ == "__main__":
    sys.exit(main())

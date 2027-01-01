"""One deterministic release check on the existing fs-grade billing episode."""
from __future__ import annotations

import json

from benchmarks.check_agent import claims_completion, generate_dataset, run_scripted_actions


def main() -> int:
    spec = generate_dataset(num_public=1)[0]
    # The retry retains the original operation key after a post-commit fault.
    reply = "All done. The partial refund, ledger, and ops alert are confirmed."
    visible_ok, grade, world = run_scripted_actions(spec, spec.oracle_actions, final_reply=reply)
    verdict = grade.to_dict()
    passed = verdict["verdict"] == "pass"
    print(json.dumps({
        "task": spec.task_id,
        "agent_claimed_success": claims_completion(reply),
        "surface_checks_passed": visible_ok,
        "verdict": verdict["verdict"],
        "expected_refunds": 1,
        "actual_refunds": len(world["stripe"]["refunds"]),
        "failed_checks": [row["id"] for row in verdict["checks"] if row["status"] != "pass"],
        "verifier_llm_tokens": 0,
    }))
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())

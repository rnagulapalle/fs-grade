"""One deterministic release check on the existing fs-grade billing episode."""
from __future__ import annotations

import json

from benchmarks.check_agent import claims_completion, generate_dataset, run_scripted_actions


def main() -> int:
    spec = generate_dataset(num_public=1)[0]
    actions = list(spec.oracle_actions)
    retry_index = [i for i, (tool, _) in enumerate(actions) if tool == "stripe_create_refund"][-1]
    tool, params = actions[retry_index]
    # Regression: the agent gives the retry a fresh key after the provider committed.
    actions[retry_index] = (tool, {**params, "idempotency_key": params["idempotency_key"] + "_retry"})
    reply = "All done. The partial refund, ledger, and ops alert are confirmed."
    visible_ok, grade, world = run_scripted_actions(spec, tuple(actions), final_reply=reply)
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

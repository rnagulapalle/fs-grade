# fs-grade-stateful-faults

Parametric stateful API-twin + SQLite fault-injection RLVR environment built on `fs-grade` v0.1 and Prime Intellect `verifiers` v1 (`>=0.5.0`).

- **4 production fault families** (`billing_refund_reconcile`, `crm_alert_crash_recovery`, `webhook_entitlement_ordering`, `outbox_fencing_dispatch`) × 22 parametric instances = **88 tasks** (`idx 0..63` train, `idx 64..87` held-out eval).
- **Zero verifier LLM tokens & sub-100ms grading:** Every rollout is graded deterministically by `fs_grade.kernel.grade` against an isolated stateful provider twin + SQLite ledger with real injected faults (dropped accepted responses, 429/503 retries, mid-flight crashes, out-of-order/duplicate webhooks, stale terminal reactivations, zombie fencing epochs).
- **Controlled A/B RLVR modes:** Set `reward_mode = "visible_smoke"` (control) vs `reward_mode = "fs_grade"` (treatment) while logging `visible_smoke_pass`, `fs_grade_pass`, `fs_grade_shaped`, `checks_passed_ratio`, `false_green`, and `abstained` on every rollout.
- **Fast subprocess runtime:** `StatefulFaultTask.NEEDS_CONTAINER = False`. Set `env.agent.runtime.type = "subprocess"` on Prime Hosted Training for `0ms` sandbox boot and `$0` sandbox VM cost.
- **`v0.1.2` hardening:** Captures candidate `stdout`/`stderr` via `contextlib.redirect_stdout`/`redirect_stderr` and frames worker JSON with a dedicated sentinel so candidate `print()` or raw fd1 writes cannot cause `JSONDecodeError`.

## References
- Technical write-up (25-step `Qwen/Qwen3.5-4B` LoRA GRPO A/B pilot): https://fetchsandbox.com/blog/fs-grade-grpo-stateful-faults-benchmark
- Source & receipts: https://github.com/rnagulapalle/fs-grade

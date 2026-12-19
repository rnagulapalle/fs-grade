# fs-grade-stateful-faults

Parametric stateful API-twin + SQLite fault-injection RLVR environment built on `fs-grade` v0.1 and Prime Intellect `verifiers` v1 (`>=0.5.0`).

- **4 production fault families** (`billing_refund_reconcile`, `crm_alert_crash_recovery`, `webhook_entitlement_ordering`, `outbox_fencing_dispatch`) × 22 parametric instances = **88 tasks** (`idx 0..63` train, `idx 64..87` held-out eval).
- **Zero LLM-judge tokens:** Every rollout is graded deterministically by `fs_grade.kernel.grade` against an isolated in-process stateful provider twin + SQLite ledger with real injected faults (dropped accepted responses, 429/503 retries, mid-flight crashes, out-of-order/duplicate webhooks, stale terminal reactivations, zombie fencing epochs).
- **Controlled A/B RLVR modes:** Set `reward_mode = "visible_smoke"` (control) vs `reward_mode = "fs_grade"` (treatment) while logging both `visible_smoke_pass`, `fs_grade_pass`, `fs_grade_hidden_fraction`, and `false_green` on every rollout.

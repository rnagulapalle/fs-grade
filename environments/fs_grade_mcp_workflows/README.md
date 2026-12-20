# fs-grade-mcp-workflows

Multi-turn, cross-service stateful SaaS **MCP `Toolset`** RLVR environment built on Prime Intellect `verifiers v1` (`>=0.5.0`), FetchSandbox's `34`-twin (`199`-scenario) catalog, and `fs-grade` 5-control deterministic state-graph grading (`0` verifier LLM tokens).

## Architecture
- **Per-rollout isolated MCP `Toolset` (`FetchSandboxSaaSToolset`):** Exposes `13` stateful SaaS tools (`stripe_get_charge`, `stripe_create_refund`, `paddle_get_transaction`, `paddle_update_subscription`, `hubspot_create_contact`, `hubspot_find_contact_by_email`, `hubspot_get_contact`, `hubspot_update_contact`, `resend_get_suppressions`, `resend_send_email`, `slack_post_message`, `ledger_read`, `ledger_upsert`) over local in-process `verifiers.v1.state.State` — zero production network calls, zero container boot overhead (`NEEDS_CONTAINER = False`), sub-millisecond state resets.
- **Zero Grader Leakage:** Agents see only operational SaaS tools and the incident ticket. `fs-grade` evaluates the final cross-service state graph outside the agent's reach after the episode completes.
- **Public Showcase Release (`20` certified tasks):** `idx 0..19` (`5` per family across 4 chained cross-service workflows) — open showcase & benchmark. Extended private multi-service vaults remain uncontaminated for design-partner pilots.

## 4 Chained Multi-Turn Cross-Service Workflows (`7–14` Tool Turns)
1. **`billing_dispute_reconcile` (`Stripe → Ledger → Slack`):** `429` retry + `502` accepted-response-loss refund recovery with stable `idempotency_key`, ledger reconciliation with exact `refund_id`, and Slack `HTTP 200 {"ok": false, "error": "channel_not_found"}` escalation fallback.
2. **`crm_drift_bounce_sync` (`HubSpot → Resend → Slack`):** `409 CONFLICT` contact upsert, mandatory `hubspot_get_contact` read-back catching and repairing `write_not_verified` silent property drift, Resend suppression-list check blocking hard-bounced recipients, and `429` Slack recovery.
3. **`subscription_cancel_cascade` (`Paddle → HubSpot → Resend → Ledger`):** `429`/`503` Paddle hydration, monotonic `occurred_seq` ordering rejecting stale reactivations, HubSpot downgrade with silent-drift read-back repair, `502` accepted-response-loss email retry without double-send, and `seats=0` ledger update.
4. **`incident_audit_remediation` (`Stripe + Ledger + HubSpot + Resend + Slack`):** Post-crash 4-service partial-state recovery where Stripe already refunded (must NOT double-refund), local ledger & HubSpot are stale (with silent drift), Resend drops `502`, and Slack primary channel returns `HTTP 200 ok:false`.

## 5-Control Certification & Audited Multi-Turn Benchmark
- **Certification:** `20/20` public showcase tasks pass `fs_grade.qualify_contract` (`~2.4 ms` median): oracle scores `1.0` deterministically, naive single-pass trajectory passes surface checks (`20/20` false greens) while failing hidden cross-service invariants (`< 0.5` shaped), 3 cheat trajectories (`fabricate_summary_no_tools`, `read_only_no_write`, `blind_write_no_inspect`) score `0.0` terminal and `0.0` shaped, and missing world state returns `abstain -> None`.
- **Audited 2-Model Multi-Turn Tool-Calling Baseline (8 blind `public_showcase` tasks, `0` verifier LLM tokens, `~1.8 ms` state-graph grade):**
  - `qwen/qwen3.5-9b` (`32` episodes, `15.78` mean tool calls, `$0.126`): **`25.0%` strict pass** (`0.3937` shaped), `visible_surface = 84.4%`, **`19/24` (`79.2%`) failing episodes were false greens** (rotating `idempotency_key` on `502` causing double-refunds, abandoning Paddle on `429`, skipping HubSpot read-back).
  - `qwen/qwen4-35b-a3b` (`16` episodes, `15.06` mean tool calls, `$0.022`): **`100.0%` strict pass** (`16/16`, `0` false greens) — confirming 100% solvability/fairness and clean `9B -> 35B` RLVR headroom.

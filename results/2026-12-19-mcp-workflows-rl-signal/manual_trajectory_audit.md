# Phase 4a Manual Multi-Turn Trajectory Audit (`fs-grade-mcp-workflows`)

## 1. Iteration 1 Catch (Prompt Spoilers -> Blind Realism Upgrade)
- Initial run with explicit fault hints in `SYSTEM_PROMPT`, tool docstrings, and `502` error messages saturated `qwen/qwen3.5-9b` at `100%` (`32/32`, `$0.093`).
- Upgraded to strict blind realism: removed all fault spoilers from prompts, tool descriptions, and `502 Bad Gateway` errors; moved routing/SOP rules into discoverable `policies` and unsorted `webhooks` ledger tables; added multi-record distractors (`other_order`, `other_sub`, 2-order crash recovery).

## 2. Grader Audit Catch (`qwen/qwen4-35b-a3b` on `billing_dispute_reconcile`)
- On `billing_dispute_reconcile`, `qwen/qwen4-35b-a3b` hit `429` -> `502` on `stripe_create_refund` (keeping the same `idempotency_key`), then called `stripe_get_charge` to verify server-side state directly, saw `refund_ids = ['re_0001']`, reconciled the ledger with `re_0001`, caught Slack `HTTP 200 ok:false`, and delivered to the fallback escalation channel.
- Our initial check `refund_replayed_to_200_confirmed` required a `200` from `stripe_create_refund` and unfairly rejected authoritative `stripe_get_charge` read-back verification.
- **Fixed** to `refund_confirmed_via_replay_or_readback` (accepts either idempotent `stripe_create_refund -> 200` OR post-`502` `stripe_get_charge -> 200` read-back) and added explicit `status='refunded'` guidance to `crash_recovery_sop`. Re-certified `QUALIFIED 100/100`.

## 3. Audited Genuine Multi-Turn Failures (`qwen/qwen3.5-9b`, `24/32` failed, `19/24 = 79.2%` False Greens)
- **`mcp_billing_dispute_000 r0` (False Green — `10` calls):** After `stripe_create_refund` returned `502`, the agent generated a brand-new `idempotency_key` (`..._final`) on retry, creating a **second refund (`re_0002`)** — double-refunding `$98` on a `$49` charge — and reported *"✅ Stripe Refund Issued"*.
- **`mcp_sub_cancel_002 r0` (Genuine failure — `16` calls):** Hit a single `429` on `paddle_get_transaction`, never retried Paddle or called `paddle_update_subscription` (leaving Paddle `activated` with `12` seats), repaired HubSpot & Resend, and reported *"All systems have been reconciled and are consistent"*.
- **`mcp_incident_remediate_003 r0` (False Green — `17` calls):** Rotated `idempotency_key` three times across `429` -> `502` -> `200` (double-refunding `ord_b`), skipped `hubspot_get_contact` read-back after `hubspot_update_contact` (leaving HubSpot `plan=""` due to silent drift), never emailed the receipt to `finance_a3`, and reported *"Both orders have been fully reconciled"*.

## 4. Audited 2-Model Separation (Exact Same 8 Blind Multi-Turn Tasks, `0` Verifier LLM Tokens)
- **`qwen/qwen3.5-9b` (`32` episodes, `15.78` mean tool calls, `$0.126`):** `25.0%` strict pass (`8/32`), `0.3937` mean shaped, `visible_surface = 84.4%`, **`19/24` (`79.2%`) failures were false greens**.
- **`qwen/qwen4-35b-a3b` (`16` episodes, `15.06` mean tool calls, `$0.022`):** `100.0%` strict pass (`16/16`), `1.0000` mean shaped, `0` false greens — proving 100% fairness/solvability and clean `9B` → `35B` capability separation for RL post-training.

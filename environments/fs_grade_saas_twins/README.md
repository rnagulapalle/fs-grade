# fs-grade-saas-twins

Certified, zero-LLM-token `verifiers v1` (`>=0.5.0`) RLVR environment bridging FetchSandbox's maintained 34-twin SaaS catalog (`199` provider fault scenarios) with `fs-grade` 5-control automated qualification (`qualify_contract`).

## Flagship Providers (100 tasks: 80 train / 20 unseen held-out eval)
1. **Stripe (`stripe_signed_webhook_replay`)** — `signed_event_with_mutated_body` raw-body HMAC verification, stale timestamp replay defense, atomic `webhook_retries` idempotency, invalid-amount rejection.
2. **Paddle (`paddle_entitlement_recovery`)** — `recovery_rate_limited` (`429`) & `recovery_server_error` (`503`) retries, monotonic `occurred_seq` ordering, canceled seat revocation, duplicate idempotency.
3. **Slack (`slack_ok_false_alert_delivery`)** — Slack's signature `HTTP 200 {"ok": false, "error": "channel_not_found"}` trap, `429` retry recovery, alert deduplication, dead-letter replayability.
4. **HubSpot (`hubspot_crm_readback_sync`)** — `409` natural-key email conflict upsert, mandatory `get_contact` authoritative read-back catching `write_not_verified` silent drift, case-normalized idempotency.
5. **Resend (`resend_bounce_suppression`)** — Hard-bounce vs soft-bounce & complaint permanent suppression (surviving out-of-order `email.delivered`), `429`/`502` (`accepted_response_loss`) idempotent retry without double-sends, non-retryable `422` failure persistence, and recipient-safe idempotency conflict rejection.

## Verification & Calibration
- **5-Control Certification:** `100/100` tasks certified via `fs_grade.qualify_contract` (Oracle passes `1.0`, buggy starter fails `<0.5` shaped while passing visible smoke `100/100`, 3 cheat/reward-hack policies score `0.0` terminal and `0.0` shaped, deterministic repeats match digest-for-digest, missing evidence returns `abstain -> None`).
- **Isolation & Speed:** `SaasTwinTask.NEEDS_CONTAINER = False`; isolated subprocess worker with `redirect_stdout`/`stderr` + sentinel framing; `~65–77 ms` median grading latency; `0` verifier LLM tokens. Set `env.agent.runtime.type = "subprocess"` on Prime Hosted Training for `$0` sandbox boot cost.
- **Open-weight calibration (`qwen/qwen3.5-9b`, 10 unseen eval tasks × `k=4` = 40 rollouts, `$0.0099`):** `pass@1 = 42.5% -> pass@2 = 55.0% -> pass@4 = 60.0%` (`+17.5 pp` headroom), `0` abstains, `0` timeout/parse errors, `8/23` (`34.8%`) failing rollouts passed visible smoke while failing hidden invariants.

## References
- Benchmark write-up: https://fetchsandbox.com/blog/fs-grade-grpo-stateful-faults-benchmark
- Source & receipts: https://github.com/rnagulapalle/fs-grade

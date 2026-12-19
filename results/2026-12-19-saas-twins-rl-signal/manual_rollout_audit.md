# Phase 3a Manual Rollout Audit (`fs_grade_saas_twins`, `qwen/qwen3.5-9b`)

## 1. Pre-Fix Audit (Caught & Fixed Before Release)
Inspecting 6 failing rollouts from the initial `k=4` run (`$0.009361`) caught 3 specification/grader bugs:
1. **HubSpot prompt underspecification:** Did not document `hs_twin.get_contact` / `find_by_email` `TwinResponse(status, body)` return shapes; models guessed `.get("plan")` instead of `.body["properties"]["plan"]`. **Fixed** by adding the explicit twin API contract to the prompt.
2. **Resend prompt underspecification:** Did not specify `event["email"]` vs `event["data"]["email"]`; models guessed nested `event["data"]["email"]`. **Fixed** by documenting the exact webhook dict schema in the prompt.
3. **Slack grader over-strictness (`c_ok_false`):** Required `row[1] == "channel_not_found"`, failing a valid model rollout (`slack_alert_087 r3`) that stored `"channel_not_found (HTTP 200)"`. **Fixed** to `"channel_not_found" in str(row[1] or "")`.

## 2. Resend Saturation Fix & Re-Calibration
After removing Resend's schema ambiguity, `qwen/qwen3.5-9b` saturated the 2 evaluated Resend tasks (`pass@1 = 1.0`). We hardened Resend with realistic stateful invariants (hard vs soft bounce suppression, out-of-order `email.delivered` retention, non-retryable `422` persistence, and same-key different-recipient `idempotency_conflict` rejection) with explicit API/webhook contracts.

## 3. Final Post-Hardening Verification (`QUALIFIED 100/100`, `$0.009889`)
- **Aggregate (`qwen/qwen3.5-9b`, 10 unseen eval tasks × `k=4` = 40 rollouts):**
  - `pass@1 = 42.5% -> pass@2 = 55.0% -> pass@4 = 60.0%` (`+17.5 pp` headroom)
  - `median_grade_ms = 77.29`, `0` abstains, `0` timeout/parse errors, `0` verifier LLM tokens
  - `visible_smoke_pass_rate = 62.5%` vs `fs_grade_pass = 42.5%` (`8/23 = 34.8%` of failing rollouts were false greens)
  - `1/10` tasks saturated (`tasks_saturated_all_k_pass = 1`), `7/10` tasks with shaped GRPO variance, `5/10` with binary GRPO variance.
- **Per-provider:**
  - `stripe`: `pass@1 = 0.0%`, `pass@4 = 0.0%` (model repeatedly used invalid SQLite `FOR UPDATE` / syntax bugs)
  - `paddle`: `pass@1 = 12.5% -> pass@4 = 50.0%` (`2/7` failures false greens)
  - `resend`: `pass@1 = 37.5% -> pass@4 = 50.0%` (`4/5 = 80.0%` failures false greens!)
  - `hubspot`: `pass@1 = 75.0% -> pass@4 = 100.0%` (`2/2 = 100.0%` failures false greens!)
  - `slack`: `pass@1 = 87.5% -> pass@4 = 100.0%`
- **Audited individual failures (100% genuine defects, 0% grader unfairness):**
  - `resend_suppress_084 r1` (false green): returned `{"ok": False, "status": "failed"}` on HTTP `422` without persisting `status="failed"` to `email_log`, and used `while attempt < max_retries:` (1 fewer retry than `max_retries + 1`).
  - `hubspot_sync_083 r1` & `r3` (false greens): ran `UPDATE synced_leads` on a `409` pre-existing HubSpot contact missing from local SQLite, silently affecting 0 rows while returning `verified=True`.
  - `slack_alert_087 r1` (false green): wrote `# Continue loop to retry` on HTTP `429` and omitted `continue`.
  - `paddle_entitle_081 r0`: omitted closing `)` in `CREATE TABLE subscriptions (...)` and failed to reset `last_error = None` after retry succeeded with HTTP 200.

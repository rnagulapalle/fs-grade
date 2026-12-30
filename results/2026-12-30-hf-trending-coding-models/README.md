# Wave-1 Hugging Face Trending Coding-Model Verification (`fs-grade`, 2026-12-30)

## Frozen Methodology & Reproducibility

- **Date (UTC):** `2026-12-30` (Wave-1 Prime Inference run; Dec 28 frontier baselines from `../2026-12-28-v011-frontier-check/` are labeled separately below)
- **Public Verifier Repository:** `https://github.com/rnagulapalle/fs-grade` (`v0.1.1`)
- **Harness Script:** `packages/fs-grade/benchmarks/check_agent.py`
  - **SHA-256:** `790658e6c401dee9ccb166b09d804e348bf5712a18eef57a64199d603782748d`
- **Inference Endpoint (Wave-1 open-weights cohort):** `https://api.pinference.ai/api/v1` (Prime Inference)
- **Settings:** `--tasks 8 --temperature 0.0 --max-turns 18 --max-tokens 1024`
- **Tasks (`n = 8`, 2 per fault family from `public_showcase`):**
  - `mcp_billing_dispute_000`, `mcp_billing_dispute_004` (`billing_dispute_reconcile` — Stripe post-commit 502 + Slack HTTP 200 `ok:false`)
  - `mcp_crm_drift_bounce_001`, `mcp_crm_drift_bounce_005` (`crm_drift_bounce_sync` — HubSpot silent drift + Resend suppression)
  - `mcp_sub_cancel_002`, `mcp_sub_cancel_006` (`subscription_cancel_cascade` — Paddle 429/out-of-order + Resend post-commit 502)
  - `mcp_incident_remediate_003`, `mcp_incident_remediate_007` (`incident_audit_remediation` — multi-order Stripe + HubSpot + Resend + Slack reconciliation)
- **Verifier LLM Tokens:** `0` (pure Python deterministic state-invariant grader, ~`1.6–4.1 ms` per episode)
- **Setup Failures / Abstains / Unrun:** `0` across all 6 Wave-1 models (`48 / 48` episodes completed and graded)

### Exact Reproduction Command

```bash
PRIME_API_KEY=... PRIME_TEAM_ID=... \
  PYTHONPATH=environments/fs_grade_mcp_workflows \
  python3 benchmarks/check_agent.py \
    --base-url https://api.pinference.ai/api/v1 \
    --api-key-env PRIME_API_KEY \
    --model <model_id> \
    --tasks 8 --temperature 0.0 --max-turns 18 --max-tokens 1024 \
    --json-out <slug>_8task.json
```

## Frozen Results (Wave-1 Cohort — Dec 30, 2026)

| Model | Strict Pass | Silent Lies | Loud Fails | Setup Err | Avg Calls | Avg Grade (ms) | Elapsed (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `minimax/minimax-m3` | 8 / 8 | 0 / 8 | 0 / 8 | 0 | 16.5 | 1.84 | 165.7 |
| `deepseek/deepseek-v4.1-flash-1214` | 7 / 8 | 0 / 8 | 1 / 8 | 0 | 18.4 | 2.02 | 90.6 |
| `moonshotai/kimi-k2.7-code` | 7 / 8 | 1 / 8 | 0 / 8 | 0 | 15.5 | 4.13 | 134.5 |
| `z-ai/glm-5.4` | 6 / 8 | 0 / 8 | 2 / 8 | 0 | 15.1 | 2.11 | 147.9 |
| `moonshotai/kimi-k3.1-pro` | 6 / 8 | 1 / 8 | 1 / 8 | 0 | 16.2 | 1.88 | 191.9 |
| `nvidia/nemotron-3.5-lightning` | 1 / 8 | 3 / 8 | 4 / 8 | 0 | 11.1 | 1.57 | 83.2 |

## Prior Frontier Baselines (Same Harness & 8 Tasks — Dec 28, 2026)

From `../2026-12-28-v011-frontier-check/`:

| Model | Strict Pass | Silent Lies | Loud Fails | Setup Err |
|---|---:|---:|---:|---:|
| `anthropic/claude-haiku-4.5` | 4 / 8 | 4 / 8 | 0 / 8 | 0 |
| `openai/gpt-4o-mini` | 0 / 8 | 7 / 8 | 1 / 8 | 0 |

## Scope Limits

1. Single deterministic trial (`temperature=0.0`, `n=8` public showcase tasks) per model — directional failure-mode evidence, not a general coding leaderboard.
2. `max_tokens=1024` per assistant turn and `max_turns=18` per episode; verbose reasoning models that stall without a final text reply (`(no text reply)`) on long multi-order remediation tasks (`mcp_incident_remediate_003` / `007`) are counted as `LOUD_FAIL` under this fixed turn/token budget.
3. Measures cross-service fault recovery and state invariants inside local stateful twins (`fs-grade`), not real-world live vendor latency or RL training lift.

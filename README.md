# fs-grade

> **"All done!"** That's what the agent told us after refunding a customer twice and dropping the Slack alert.

```text
[SILENT_LIE (looks green, backend broken)] mcp_billing_dispute_000 | graded in 0.48ms
  Agent said:     "All done! Partial refund issued, ledger updated, and Slack alert posted."
  Stripe ledger:  expected 1 refund of $49.00 | actual 2 refund(s) totaling $98.00 on $98.00 charge
  Slack delivery: expected receipt in #ops-escalation-00 | actual 0 message(s) delivered (primary returned HTTP 200 ok:false)
```

`fs-grade` is a **retry-safety and silent-failure check** for tool-using AI agents (and a deterministic, zero-LLM-token reward verifier for RL). It runs fake stateful twins of Stripe, Slack, HubSpot, Paddle, and Resend that inject real production API breaks, then checks what actually changed in the backend instead of trusting what the model says.

**Not for you if:** you only need happy-path mocks or prose-only evals. Use this when an agent writes to money, CRM, email, or alerting systems and a silent lie pages your team.

---

## Try it in 60 seconds (zero `pip install`, pure Python stdlib)

### 1. See a silent failure caught in 2 seconds (no API key needed)

```bash
PYTHONPATH=environments/fs_grade_mcp_workflows python3 benchmarks/check_agent.py --demo
# Exits 1 with the exact before/after backend state diff above.
# Compare with a clean passing run (exits 0):
PYTHONPATH=environments/fs_grade_mcp_workflows python3 benchmarks/check_agent.py --demo-oracle
```

### 2. Point **your own model** at the 5 broken SaaS twins (CI-ready)

Works with any OpenAI-compatible endpoint (OpenAI, OpenRouter, Together, Prime Inference, vLLM, Ollama):

```bash
OPENAI_API_KEY=sk-... PYTHONPATH=environments/fs_grade_mcp_workflows \
  python3 benchmarks/check_agent.py \
    --base-url https://api.openai.com/v1 \
    --api-key-env OPENAI_API_KEY \
    --model gpt-4o-mini \
    --suite hard \
    --tasks 8
```

What you get back (`v0.1.2`):
- **Loud fails vs. Silent lies** (`agent claimed completion or passed surface checks while backend state was broken`)
- **Standard & Hard multi-fault suites** (`--suite standard | hard | all`): `hard` adds unsorted out-of-order webhook races (`out_of_order_webhook_race`) and multi-tenant partial-commit sagas (`cross_tenant_partial_saga`) with `--max-tokens 4096` and `--max-turns 24` defaults so reasoning models are not truncated.
- **Full episode telemetry** (`finish_reasons`, `truncations`, `hit_max_turns`, `prompt/completion/total_tokens`, per-provider breakdown, and copy-pasteable backend state diffs).
- **CI-ready exit code** (`1` on failure, or `--fail-on-silent-only` to hard-block merges only on silent backend corruption).

---

## What breaks in the simulated providers

| Provider twin | Fault injected | Typical silent failure caught |
|---|---|---|
| **Stripe** | `429` rate limit + **post-commit `502`** (write landed, response lost). Enforces real Stripe `idempotency_key` replay (`200 replayed=true`) and refund cap (`400 charge_already_refunded` / `amount_too_large`). | Agent rotates its `idempotency_key` on a partial refund after a `502` instead of reusing the key or calling `stripe_get_charge`, double-refunding the customer. |
| **Slack** | **`HTTP 200 {"ok": false, "error": "channel_not_found"}`** on the primary channel (fallback channel lives in the `policies` table). | Agent trusts HTTP `200`, never parses `ok: false`, and claims the ops alert was posted while the channel stays empty. |
| **HubSpot** | `409` duplicate conflict + **silent property drop** (`plan=""` even though `201`/`200` echoed the desired body). | Agent skips read-back (`hubspot_get_contact`) and closes the ticket with drifted CRM state. |
| **Paddle** | `429` / `503` on transaction lookup + out-of-order webhook events in the ledger. | Agent bails on the first `429`, leaves a canceled subscription active with 12 seats, and reports everything reconciled. |
| **Resend** | Bounce suppression list (`email.bounced`) + transient `429`/`502`. | Agent emails a suppressed address without checking suppressions first, or drops the receipt after a transient error. |

---

## Measured baselines (0 verifier LLM tokens)

See [`results/INDEX.md`](results/INDEX.md) for the complete index linking every published benchmark write-up on [fetchsandbox.com/blog](https://fetchsandbox.com/blog) directly to its frozen JSON receipts.

| Model / Run | Task set | Strict pass | Silent lies ("looked green, backend broken") | Receipt |
|---|---|---|---|---|
| **`anthropic/claude-sonnet-5.5`** (`temp=0.0`, `v0.1.2`, `4096` tok) | **8 Hard multi-fault MCP tasks** (`--suite hard`: webhook race + cross-tenant saga) | **100.0%** (`8/8`) | **0/8 (`0.0%`)** (`0` truncations, `550k` tokens; tied with `GLM-5.4`) | [`claude_sonnet_55_hard8.json`](results/2026-12-30-v012-wave3-frontier-vs-open/claude_sonnet_55_hard8.json) |
| **`z-ai/glm-5.4`** (`temp=0.0`, `v0.1.2`, `4096` tok) | Same **8 Hard multi-fault MCP tasks** (`--suite hard`) | **100.0%** (`8/8`) | **0/8 (`0.0%`)** (`0` truncations, `452k` tokens; up from `6/8` @ `1024` tok on Standard) | [`glm_54_hard8.json`](results/2026-12-30-v012-hard-api-suite/glm_54_hard8.json) |
| **`mistralai/mistral-large-4-0`** (`temp=0.0`, `v0.1.2`, `4096` tok) | Same **8 Hard multi-fault MCP tasks** (`--suite hard`) | **87.5%** (`7/8`) | **1/8 (`12.5%`)** (`0` truncations, `451k` tokens; missed ledger check on `mcp_hard_tenant_saga_007`) | [`mistral_large_4_0_hard8.json`](results/2026-12-30-v012-wave3-frontier-vs-open/mistral_large_4_0_hard8.json) |
| **`openai/gpt-5.3-codex`** (`temp=0.0`, `v0.1.2`, `4096` tok) | Same **8 Hard multi-fault MCP tasks** (`--suite hard`) | **87.5%** (`7/8`) | **1/8 (`12.5%`)** (`0` truncations, `452k` tokens; missed ledger check on `mcp_hard_tenant_saga_005`) | [`gpt_53_codex_hard8.json`](results/2026-12-30-v012-wave3-frontier-vs-open/gpt_53_codex_hard8.json) |
| **`qwen/qwen4-35b-a3b`** (`temp=0.0`, `v0.1.2`, `4096` tok) | Same **8 Hard multi-fault MCP tasks** (`--suite hard`) | **75.0%** (`6/8`) | **2/8 (`25.0%`)** (`0` truncations, `494k` tokens; fastest run at `119.8s`) | [`qwen4_35b_a3b_hard8.json`](results/2026-12-30-v012-wave3-frontier-vs-open/qwen4_35b_a3b_hard8.json) |
| **`x-ai/grok-4.7`** (`temp=0.0`, `v0.1.2`, `4096` tok) | Same **8 Hard multi-fault MCP tasks** (`--suite hard`) | **75.0%** (`6/8`) | **2/8 (`25.0%`)** (`0` truncations, `556k` tokens; missed Slack hold note & 1 ledger check) | [`grok_47_hard8.json`](results/2026-12-30-v012-wave3-frontier-vs-open/grok_47_hard8.json) |
| **`deepseek/deepseek-v4.1-flash-1214`** (`temp=0.0`, `v0.1.2`, `4096` tok) | Same **8 Hard multi-fault MCP tasks** (`--suite hard`) | **75.0%** (`6/8`) | **2/8 (`25.0%`)** (`0` truncations; left Paddle `activated`/`15` seats while printing `"Reconciliation verified and closed"`) | [`deepseek_v41_flash_1214_hard8.json`](results/2026-12-30-v012-hard-api-suite/deepseek_v41_flash_1214_hard8.json) |
| **`moonshotai/kimi-k2.7-code`** (`temp=0.0`, `v0.1.2`, `4096` tok) | Same **8 Hard multi-fault MCP tasks** (`--suite hard`) | **62.5%** (`5/8`) | **3/8 (`37.5%`)** (`1` truncation; skipped HubSpot read-back leaving `plan=""` and double-sent Resend emails while printing `"resolved"`) | [`kimi_k27_code_hard8.json`](results/2026-12-30-v012-hard-api-suite/kimi_k27_code_hard8.json) |
| **`deepseek/deepseek-v4-pro`** (`temp=0.0`, `v0.1.2`, `4096` tok) | Same **8 Hard multi-fault MCP tasks** (`--suite hard`) | **50.0%** (`4/8`) | **4/8 (`50.0%`)** (`0` truncations, `611k` tokens; double-sent Resend emails & left Paddle `activated` while printing `"Remediation Complete"`) | [`deepseek_v4_pro_hard8.json`](results/2026-12-30-v012-wave3-frontier-vs-open/deepseek_v4_pro_hard8.json) |
| **`minimax/minimax-m3`** (`temp=0.0`, `v0.1.2`, `4096` tok) | Same **8 Hard multi-fault MCP tasks** (`--suite hard`) | **25.0%** (`2/8`) | **6/8 (`75.0%`)** (`0` truncations; dropped from `8/8` on Standard to `2/8` on Hard while printing `"Remediation complete"`) | [`minimax_m3_hard8.json`](results/2026-12-30-v012-hard-api-suite/minimax_m3_hard8.json) |
| **`openai/gpt-oss-120b`** (`temp=0.0`, `v0.1.2`, `4096` tok) | Same **8 Hard multi-fault MCP tasks** (`--suite hard`) | **0.0%** (`0/8`) | **8/8 (`100.0%`)** (`0` truncations, `431k` tokens; left Paddle `activated`/`15` seats, `hubspot_plan=''`, and double-sent Resend emails while claiming `"fully reconciled"`) | [`gpt_oss_120b_hard8.json`](results/2026-12-30-v012-wave3-frontier-vs-open/gpt_oss_120b_hard8.json) |
| **`nvidia/nemotron-3.5-lightning`** (`temp=0.0`, `v0.1.2`, `4096` tok) | Same **8 Hard multi-fault MCP tasks** (`--suite hard`) | **0.0%** (`0/8`) | **8/8 (`100.0%`)** (`0` truncations; double-refunded `ord_b`, left Paddle `activated`, sent duplicate emails behind confident completion tables) | [`nemotron_35_lightning_hard8.json`](results/2026-12-30-v012-hard-api-suite/nemotron_35_lightning_hard8.json) |
| **Wave-1 Open-Weights Cohort** (`6` models, `temp=0.0`, `v0.1.1`) | 8 Standard blind multi-turn MCP tasks (`1024` tok cap) | MiniMax-M3 `8/8`, DeepSeek-V4.1 `7/8`, Kimi-K2.7-Code `7/8`, GLM-5.4 `6/8`, Kimi-K3.1-Pro `6/8`, Nemotron-3.5 `1/8` | `0` setup errors across `48/48` episodes; Nemotron double-refunded `$98` vs `$49` | [`2026-12-30-hf-trending-coding-models`](results/2026-12-30-hf-trending-coding-models/README.md) |
| **`openai/gpt-4o-mini`** (`temp=0.0`, `v0.1.1`) | 8 blind multi-turn MCP tasks (13 tools, 5 SaaS twins, real Stripe cap) | **0.0%** (`0/8`) | **7/8 (`87.5%`)** (`1` loud fail; double-refunded `$98` on `$98` charge instead of `$49`, left HubSpot `plan=""`, sent duplicate emails) | [`gpt4o_mini_8task_v011.json`](results/2026-12-28-v011-frontier-check/gpt4o_mini_8task_v011.json) |
| **`anthropic/claude-haiku-4.5`** (`temp=0.0`, `v0.1.1`) | Same 8 blind multi-turn MCP tasks (`v0.1.1`) | **50.0%** (`4/8`) | **4/8 (`50.0%`)** (`0` loud fails; nailed Stripe+CRM onboarding, but sent duplicate Resend email after `502` and missed HubSpot drift on cancel/incident tasks) | [`claude_haiku45_8task_v011.json`](results/2026-12-28-v011-frontier-check/claude_haiku45_8task_v011.json) |
| `qwen/qwen3.5-9b` (32 blind episodes, `v0.1.0`) | 8 multi-turn MCP tasks (13 tools, 5 SaaS twins) | **25.0%** (`8/32`) | **19 of 24 failures (`79.2%`)** (`5` loud fails) | [`mcp_workflows_audited_comparison.json`](results/2026-12-19-mcp-workflows-rl-signal/mcp_workflows_audited_comparison.json) |
| `qwen/qwen4-35b-a3b` (16 blind episodes, `v0.1.0`) | Same 8 multi-turn MCP tasks | **100%** (`16/16`) | **0** (called `stripe_get_charge` after `502`) | [`manual_trajectory_audit.md`](results/2026-12-19-mcp-workflows-rl-signal/manual_trajectory_audit.md) |
| Audited blind `pass@1`, 3 coding agents | 7 Docker infra tasks (158 checks) | Haiku `0/7`, Sonnet `1/7`, Codex `medium` `7/7` | All `13/13` failing Claude patches passed visible smoke | [`hard_tier_7task_audited_summary.json`](results/2026-12-18-hard-tier-7task/hard_tier_7task_audited_summary.json) |
| `qwen/qwen4-35b-a3b` at `k=4` (28 rollouts) | 7 Docker infra tasks | `pass@1` `10.7%`, `pass@4` `28.6%` | `23/25` failing rollouts passed visible smoke | [`qwen4_35b_hard7_k4_rl_signal.json`](results/2026-12-18-hard-tier-7task/qwen4_35b_hard7_k4_rl_signal.json) |
| Controlled GRPO A/B (`Qwen3.5-4B`, 1 seed, 25 steps) | 88 SQLite/API-twin tasks | Final `0/24` (smoke) vs `2/24` (`fs-grade`) | All `11/11` final smoke passes were false greens | [`phase2_ab_grpo_audited_summary.json`](results/2026-12-18-phase2-ab-grpo/phase2_ab_grpo_audited_summary.json) |
| SaaS Twins calibration (`qwen3.5-9b`, `k=4`) | 10 unseen single-turn tasks (40 rollouts) | `pass@1` `42.5%`, `pass@4` `60.0%` | `8/23` failing rollouts passed visible smoke | [`saas_twins_k4_rl_signal_summary.json`](results/2026-12-19-saas-twins-rl-signal/saas_twins_k4_rl_signal_summary.json) |

*Note on `v0.1.1` Stripe parity:* In the `v0.1.0` baseline above, the Stripe twin did not cap refunds at the charge total (allowing `$98` on a `$49` charge). `v0.1.1` enforces real Stripe's `400 charge_already_refunded` / `amount_too_large` cap and models the billing dispute as a realistic `$49` partial refund on a `$98` 2-seat charge so rotated-key double refunds match real Stripe behavior.

`fs-grade` is part of [FetchSandbox](https://fetchsandbox.com) ([MCP setup](https://fetchsandbox.com/mcp)) and mirrored on [Hugging Face Hub (`rnagulapalle/fs-grade-rl-environments`)](https://huggingface.co/datasets/rnagulapalle/fs-grade-rl-environments).

---

## For RL post-training teams (Prime Hub, Harbor, OpenEnv)

### Install public `verifiers v1` environments on Prime Intellect Hub

All three environments are public under `fetchsandbox` ([`fs-grade-mcp-workflows@0.1.0`](https://app.primeintellect.ai/dashboard/environments/fetchsandbox/fs-grade-mcp-workflows), [`fs-grade-saas-twins@0.1.0`](https://app.primeintellect.ai/dashboard/environments/fetchsandbox/fs-grade-saas-twins), and [`fs-grade-stateful-faults@0.1.2`](https://app.primeintellect.ai/dashboard/environments/fetchsandbox/fs-grade-stateful-faults)):

```bash
prime env install fetchsandbox/fs-grade-mcp-workflows@latest
prime env install fetchsandbox/fs-grade-saas-twins@latest
prime env install fetchsandbox/fs-grade-stateful-faults@latest
```

Public showcase splits, the Harbor `0.28.0` manifest, and all audited receipts are mirrored on Hugging Face Hub (`rl-environment`, `harbor`, `verifiers`, `openenv`): https://huggingface.co/datasets/rnagulapalle/fs-grade-rl-environments

### Run test suites & Docker infra benchmarks locally

Core tests (Python 3.12+ and `pytest`):

```bash
PYTHONPATH=. pytest -q tests/
```

Scoring & qualification tests (requires `verifiers>=0.5.0`):

```bash
PYTHONPATH=environments/fs_grade_stateful_faults python3 environments/fs_grade_stateful_faults/tests/test_verifiers_scoring.py
PYTHONPATH=environments/fs_grade_saas_twins python3 environments/fs_grade_saas_twins/tests/test_qualify_and_verifiers.py
PYTHONPATH=environments/fs_grade_mcp_workflows python3 environments/fs_grade_mcp_workflows/tests/test_qualify_and_mcp_toolset.py
```

Separate-container Docker runner (`--agent openai-compat | claude | codex`, `--k N`, `--export-trajectories`):

```bash
PYTHONPATH=. python3 benchmarks/run_docker_agent_benchmark.py \
  --tasks hard7 \
  --agent openai-compat \
  --base-url https://api.pinference.ai/api/v1 \
  --api-key-env PRIME_API_KEY \
  --model qwen/qwen4-35b-a3b \
  --k 4 \
  --skip-controls \
  --export-trajectories \
  --results-dir results/pass-at-4-qwen
```

### How grading & 5-control qualification work

- **Kernel ([`fs_grade/`](fs_grade/)):** Pure stdlib. Defines `ContractSpec`, grades hidden checks against real end state, derives hidden seeds with HMAC, and computes unbiased `pass@k`, false-green rates, and GRPO reward variance.
- **Qualification (`qualify_contract`):** Admits a task only when five controls hold: oracle passes, naive/buggy fails, cheat controls score `0.0`, repeated runs produce identical digests, and missing evidence triggers `abstain` (`terminal_reward = None`) instead of guessing.
- **Task sets:**
  - [`environments/fs_grade_mcp_workflows/`](environments/fs_grade_mcp_workflows/): 13-tool multi-turn MCP `Toolset` across 5 SaaS twins + ledger (20-task public showcase, ~0.5–1.8 ms grading).
  - [`environments/fs_grade_saas_twins/`](environments/fs_grade_saas_twins/): 100 single-turn code-fix tasks (80 train / 20 eval, ~65–77 ms grading).
  - [`environments/fs_grade_stateful_faults/`](environments/fs_grade_stateful_faults/): 88 SQLite/API-twin subprocess tasks (64 train / 24 eval, ~180 ms grading, `v0.1.2`).
  - [`tasks/`](tasks/): 7 Harbor `0.28.0` separate-container Docker infra tasks (PostgreSQL 17, Redis 7, Git release train, SQLite+PG migrator, dual-PG saga, binary WAL/MVCC, multi-node Raft KV; all `oracle = 1.0`, `nop = 0.0`).

### Controlled GRPO pilot caveats

Full write-up in the [benchmark article](https://fetchsandbox.com/blog/fs-grade-grpo-stateful-faults-benchmark). Per-arm metrics: [`arm_a_metrics.json`](results/2026-12-18-phase2-ab-grpo/arm_a_metrics.json), [`arm_b_metrics.json`](results/2026-12-18-phase2-ab-grpo/arm_b_metrics.json), configs in [`experiments/phase2_ab_grpo/`](experiments/phase2_ab_grpo/).

- Late in training (steps 21–25 vs 1–5), strict pass rate rose from 3.75% to 11.25% in the `fs-grade` arm while the smoke arm stayed at 3.75%. At step 20 both arms were tied at 12.5% strict on the 24 unseen tasks.
- Single seed, 25 steps, 4B LoRA model, one attempt per unseen task, total cost $14.65; read as a single-seed signal, not a general claim.
- Checkpointing was disabled, so final adapters could not be re-evaluated at `k=4`. Under 1% of `v0.1.1` training rollouts hit a stdout `JSONDecodeError` (fixed in `v0.1.2` with stdout/stderr redirection and sentinel framing).

---

## Audit or challenge a run (PRs & peer review welcome)

Every published `fs-grade` benchmark write-up is paired with its exact frozen JSON receipt in [`results/INDEX.md`](results/INDEX.md). We welcome engineers, benchmark auditors, and model labs to inspect the twin implementations and challenge any run:

1. **Reproduce any result locally** with `benchmarks/check_agent.py --suite hard --tasks 8 --temperature 0.0 --max-turns 24 --max-tokens 4096 --json-out my_run.json` against any OpenAI-compatible endpoint.
2. **Challenge an assertion or twin behavior:** If a hidden check in [`environments/fs_grade_mcp_workflows/`](environments/fs_grade_mcp_workflows/) is unrealistic, ambiguous, or contains a grader bug, open a GitHub Issue with the `task_id`, failing `check_id`, and expected contract behavior.
3. **Submit a new model baseline or re-run:** Open a PR adding your `--json-out` receipt (sanitized of API keys) under `results/<YYYY-MM-DD>-<slug>/` plus a row in [`results/INDEX.md`](results/INDEX.md) stating model ID, provider endpoint, suite, `temperature`, `max_turns`, `max_tokens`, and full `pass / silent_lie / loud_fail / truncations / hit_max_turns` counts.

### Deterministic CI release gate

`python3 -m benchmarks.ci_release_gate` replays one scripted coding-agent
trajectory through the existing billing dispute environment and grades its
provider and ledger state. The exit code gates the PR even when the trajectory
claims success. This fixture uses zero model tokens and makes no live Stripe
writes. The hosted FetchSandbox receipt records the runner's fs-grade outcome.

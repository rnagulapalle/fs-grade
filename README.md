# fs-grade

> **"All done."** That's what the agent told us after refunding the same customer twice. The first refund landed, the API threw a `502`, so the agent rotated its idempotency key and refunded again.

In blind multi-turn tool runs across fake stateful twins of Stripe, Slack, HubSpot, Paddle, and Resend (`qwen/qwen3.5-9b`, 32 episodes), **19 of 24 failures looked green on the surface** while the backend state was silently broken: double refunds after a `502`, bailing on a `429`, or treating Slack's `HTTP 200 {"ok": false}` as a success.

`fs-grade` catches silent backend divergence without an LLM judge. It injects real API and infrastructure faults (post-commit `502`s, `429`s, `200 ok: false`, crashes, out-of-order webhooks), grades the actual end state deterministically (~1.8 ms for MCP workflows, ~180 ms for subprocess tasks, zero verifier LLM tokens), and plugs into both **pre-prod agent CI** and **RL post-training loops** (Harbor `0.28.0`, Prime `verifiers v1`, OpenEnv).

- **Multi-turn MCP workflows (13 tools, 5 SaaS twins):** `qwen3.5-9b` hit **25.0%** strict (`19/24` failures were false greens); `qwen4-35b-a3b` went **16/16** by calling `stripe_get_charge` to read back state after a `502` ([receipt](results/2026-12-19-mcp-workflows-rl-signal/mcp_workflows_audited_comparison.json)).
- **Controlled GRPO A/B pilot (`Qwen3.5-4B`, 1 seed, 25 steps):** Changing only the reward from visible smoke tests to `fs-grade` moved unseen strict pass at step 25 from **0/24** (all 11 smoke passes were false greens) to **2/24** (both arms tied at 12.5% at step 20; read as a single-seed signal, not a general claim, full write-up in the [benchmark article](https://fetchsandbox.com/blog/fs-grade-grpo-stateful-faults-benchmark)).

`fs-grade` is part of [FetchSandbox](https://fetchsandbox.com) ([MCP setup](https://fetchsandbox.com/mcp)) and mirrored on [Hugging Face Hub (`rnagulapalle/fs-grade-rl-environments`)](https://huggingface.co/datasets/rnagulapalle/fs-grade-rl-environments).

## Quick start

### Read the results

Each result has a committed receipt:

- Seven Docker tasks with three agents: [`hard_tier_7task_audited_summary.json`](results/2026-12-18-hard-tier-7task/hard_tier_7task_audited_summary.json)
- Seven Docker tasks with an open-weight model at `k=4`: [`qwen4_35b_hard7_k4_rl_signal.json`](results/2026-12-18-hard-tier-7task/qwen4_35b_hard7_k4_rl_signal.json)
- GRPO pilot on the 88-task environment: [`phase2_ab_grpo_audited_summary.json`](results/2026-12-18-phase2-ab-grpo/phase2_ab_grpo_audited_summary.json)
- SaaS Twins calibration: [`saas_twins_k4_rl_signal_summary.json`](results/2026-12-19-saas-twins-rl-signal/saas_twins_k4_rl_signal_summary.json), plus the [manual rollout audit](results/2026-12-19-saas-twins-rl-signal/manual_rollout_audit.md)
- Multi-turn MCP Workflows baseline: [`mcp_workflows_audited_comparison.json`](results/2026-12-19-mcp-workflows-rl-signal/mcp_workflows_audited_comparison.json), plus the [manual trajectory audit](results/2026-12-19-mcp-workflows-rl-signal/manual_trajectory_audit.md)

### Run locally

The core tests need Python 3.12+ and pytest:

```bash
PYTHONPATH=. pytest -q tests/
```

The scoring tests for the stateful faults, SaaS Twins, and multi-turn MCP Workflows environments need `verifiers>=0.5.0`:

```bash
PYTHONPATH=environments/fs_grade_stateful_faults python3 environments/fs_grade_stateful_faults/tests/test_verifiers_scoring.py
PYTHONPATH=environments/fs_grade_saas_twins python3 environments/fs_grade_saas_twins/tests/test_qualify_and_verifiers.py
PYTHONPATH=environments/fs_grade_mcp_workflows python3 environments/fs_grade_mcp_workflows/tests/test_qualify_and_mcp_toolset.py
```

All three `verifiers v1` environments are public on Prime Intellect Environments Hub ([`fs-grade-mcp-workflows@0.1.0`](https://app.primeintellect.ai/dashboard/environments/fetchsandbox/fs-grade-mcp-workflows), [`fs-grade-saas-twins@0.1.0`](https://app.primeintellect.ai/dashboard/environments/fetchsandbox/fs-grade-saas-twins), and [`fs-grade-stateful-faults@0.1.2`](https://app.primeintellect.ai/dashboard/environments/fetchsandbox/fs-grade-stateful-faults)). These are the maintained install commands:

```bash
prime env install fetchsandbox/fs-grade-mcp-workflows@latest
prime env install fetchsandbox/fs-grade-saas-twins@latest
prime env install fetchsandbox/fs-grade-stateful-faults@latest
```

Public showcase splits, the Harbor `0.28.0` manifest, and all audited receipts are also hosted on Hugging Face Hub (`rl-environment`, `harbor`, `verifiers`, `openenv`): https://huggingface.co/datasets/rnagulapalle/fs-grade-rl-environments

The Docker runner needs Docker running locally and the endpoint's API key set as an environment variable. Pass the variable's name with `--api-key-env`. The runner works with OpenAI-compatible endpoints such as Prime Intellect Inference, OpenRouter, Together or vLLM, and it also supports `--agent claude` and `--agent codex`. `--k N` sets `pass@k`, and `--export-trajectories` writes JSONL.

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

## How grading works

- **Kernel.** [`fs_grade/`](fs_grade/) is pure stdlib. It defines a `ContractSpec`, grades hidden checks against real end state, derives hidden seeds with HMAC, and reports unbiased `pass@k` and GRPO reward variance.
- **Qualification.** `qualify_contract` admits a task only when five controls hold. The oracle passes, the buggy code fails, four distinct cheat controls are rejected, two repeated runs give the same digest, and the grader abstains when evidence is missing.
- **Adapters.** Harbor `0.28.0` separate-container verifiers, OpenEnv, and Prime `verifiers`. The adapters and Prime environment configs live in this repo.

## Scope

There are four task sets. They are different kinds of work, so keep their results separate.

- **[`tasks/`](tasks/): 7 Docker incident tasks.** These are multi-file tasks where the agent only sees symptoms. Faults are injected into real infrastructure: PostgreSQL 17, Redis 7, a Git release train, a SQLite plus PostgreSQL migrator, a dual-PostgreSQL saga, a binary WAL/MVCC storage engine and a multi-node Raft KV store. The agent and the verifier run in separate Docker images. In Harbor `0.28.0`, all seven score `oracle = 1.0` and `nop = 0.0`.
- **[`environments/fs_grade_stateful_faults/`](environments/fs_grade_stateful_faults/): 88 lighter SQLite and API-twin tasks.** They cover four fault families, split into 64 training tasks and 24 unseen evaluation tasks. Grading runs in an isolated subprocess and takes about 180ms. The GRPO pilot ran here. The current version is `v0.1.2`.
- **[`environments/fs_grade_saas_twins/`](environments/fs_grade_saas_twins/): a single-turn code-fix environment with 100 tasks.** It has 80 training tasks and 20 unseen evaluation tasks, all certified with `qualify_contract`. The tasks are built from FetchSandbox SaaS twins for Stripe, Paddle, Slack, HubSpot and Resend. Grading takes about 65 to 77 ms.
- **[`environments/fs_grade_mcp_workflows/`](environments/fs_grade_mcp_workflows/): a multi-turn 13-tool MCP `Toolset` environment (20-task public showcase).** Agents chain real operational tool calls across Stripe, Paddle, HubSpot, Resend, Slack and a local ledger under blind injected faults, with zero production network calls and deterministic state-graph grading (~1.8 ms, zero verifier LLM tokens). Extended multi-service vaults remain private for design-partner pilots.

## Benchmark evidence

| Run | Task set | Result | Receipt |
|---|---|---|---|
| Audited blind `pass@1`, 3 agents | 7 Docker tasks, 158 checks | Claude Haiku 0/7, Claude Sonnet 1/7, Codex `medium` 7/7 | [`hard_tier_7task_audited_summary.json`](results/2026-12-18-hard-tier-7task/hard_tier_7task_audited_summary.json) |
| Open-weight `k=4` | 7 Docker tasks, 28 rollouts | `pass@1` 10.7%, `pass@4` 28.6% | [`qwen4_35b_hard7_k4_rl_signal.json`](results/2026-12-18-hard-tier-7task/qwen4_35b_hard7_k4_rl_signal.json) |
| GRPO A/B, reward mode only | 88 SQLite/API-twin tasks | Final 0/24 vs 2/24 strict passes on unseen tasks | [`phase2_ab_grpo_audited_summary.json`](results/2026-12-18-phase2-ab-grpo/phase2_ab_grpo_audited_summary.json) |
| SaaS Twins calibration, `k=4` | 10 unseen eval tasks, 40 rollouts | `pass@1` 42.5%, `pass@4` 60.0% | [`saas_twins_k4_rl_signal_summary.json`](results/2026-12-19-saas-twins-rl-signal/saas_twins_k4_rl_signal_summary.json) |
| Multi-turn MCP Workflows baseline | 8 blind showcase tasks, 2 models | `qwen3.5-9b` 25.0% (19/24 FG), `qwen4-35b-a3b` 100% (16/16) | [`mcp_workflows_audited_comparison.json`](results/2026-12-19-mcp-workflows-rl-signal/mcp_workflows_audited_comparison.json) |

**Three-agent run.** Each agent worked blind in an isolated workspace. It had `instruction.md`, the buggy package and the visible smoke tests, with no MCP servers configured. All 13 failing Claude patches passed the visible smoke tests. Audits of Tasks 8 and 11 found and fixed unfair or underspecified verifier checks. Both tasks were re-certified, and the saved patches were re-graded before we reported these scores.

**Open-weight run.** `qwen/qwen4-35b-a3b` ran on all seven Docker tasks. Of its 25 failing rollouts, 23 passed the visible tests while failing the hidden checks.

**GRPO pilot.** Arm A rewarded `visible_smoke` and Arm B rewarded `fs_grade`. Nothing else changed.

- Late in training, the strict pass rate roughly tripled in the fs-grade arm, from 3.75% to 11.25%. The smoke arm stayed at 3.75%.
- At step 20, both arms were tied at 12.5% strict on unseen tasks.
- At the final step, all 11 visible passes in the smoke arm were false positives.
- The two completed arms cost $14.65 together and used zero verifier LLM tokens.

Per-arm metrics are in [`arm_a_metrics.json`](results/2026-12-18-phase2-ab-grpo/arm_a_metrics.json) and [`arm_b_metrics.json`](results/2026-12-18-phase2-ab-grpo/arm_b_metrics.json). Configs and hyperparameters are in [`experiments/phase2_ab_grpo/`](experiments/phase2_ab_grpo/).

Pilot caveats:

- It used one seed, 25 steps and a 4B LoRA model, with one attempt per unseen task at each evaluation.
- Checkpointing was not enabled, so the final adapters were not saved and could not be re-evaluated at `k=4`.
- Under 1% of `v0.1.1` training rollouts hit a `JSONDecodeError` when candidate code printed to stdout. `v0.1.2` fixes this by redirecting stdout and stderr during grading and framing the result with a sentinel.
- The pilot used the lighter subprocess tasks, not the Docker tasks.

**SaaS Twins calibration.** `qwen/qwen3.5-9b` ran on 10 unseen eval tasks at `k=4`. Of the 23 failing rollouts, 8 passed visible smoke. This run checks whether the environment gives a usable signal. It is not a training result. The [manual rollout audit](results/2026-12-19-saas-twins-rl-signal/manual_rollout_audit.md) shows individual rollouts.

**Multi-turn MCP Workflows baseline.** On 8 blind multi-turn showcase tasks (~15–16 tool calls per episode, ~1.8 ms state-graph grading, zero verifier LLM tokens), `qwen/qwen3.5-9b` (32 episodes) passed 25.0% strictly, with 19 of 24 failures passing surface checks while rotating idempotency keys after 502s (double-refunding), abandoning Paddle on 429, or missing HubSpot read-back drift. `qwen/qwen4-35b-a3b` (16 episodes) passed 16/16 after an audit fix accepting authoritative `stripe_get_charge` read-back after 502. See the [manual trajectory audit](results/2026-12-19-mcp-workflows-rl-signal/manual_trajectory_audit.md).

We don't know yet whether the GRPO gap holds with more seeds, longer runs or larger models. If you run it and get something different, please open an issue.

## License

[Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0)
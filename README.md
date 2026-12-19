# fs-grade

Deterministic, zero-LLM-token grading, 5-control task qualification, RL `pass@k` signal metrics, and Harbor `0.28.0` separate-container verifiers for stateful multi-file coding-agent tasks.

Part of [FetchSandbox](https://fetchsandbox.com) ([MCP setup](https://fetchsandbox.com/mcp)).

## What this repo contains

- `fs_grade/` — pure-stdlib grading kernel (`ContractSpec`, `grade`, `qualify_contract`, HMAC hidden-seed derivation, unbiased `pass@k` / GRPO reward-variance metrics) and Harbor / OpenEnv / Prime `verifiers` adapters.
- `benchmarks/run_docker_agent_benchmark.py` — strictly blind Docker rollout & side-by-side visible-smoke vs `fs-grade` verifier harness supporting `--agent claude`, `--agent codex`, and `--agent openai-compat` (Prime Intellect Inference / OpenRouter / Together / Tinker / vLLM / OpenAI) with `--k N` (`pass@k`) and `--export-trajectories` JSONL output.
- `tests/` — core kernel, adapter, benchmark verification (Dec 8 Stripe 144-view + n8n 45-run recorded CSVs), Harbor/OpenEnv/verifiers interop, and Tasks 9–12 verifier unit tests.
- `tasks/` — seven certified hard-tier multi-file, symptom-only incident tasks with real infrastructure fault injection (separate agent and verifier Docker images):
  1. `tasks/pg-redis-settlement-incident/` — PostgreSQL 17 + Redis 7 settlement service (raw-TCP RESP fault proxy, concurrent overdraft/deadlock races, `SIGKILL`, `pg_ctl -m immediate` crash/restart).
  2. `tasks/git-release-train-incident/` — Git/CI release-train publisher (bare origin, concurrent publish races, mid-verify hotfix push, tag immutability, `SIGKILL` + stale `.git/index.lock`, non-destructive rollback).
  3. `tasks/sqlite-pg-migration-incident/` — Dual-backend SQLite + PostgreSQL 17 schema migrator (concurrent apply serialization, `SIGKILL` mid-migration, history-preserving rollback, transactional multi-statement DDL, schema/history replay verification).
  4. `tasks/pg-redis-outbox-fencing-incident/` — PostgreSQL 17 + Redis 7 outbox dispatcher with monotonic fencing epochs, zombie worker pauses, response drops, `SIGKILL`, and PG immediate crash.
  5. `tasks/two-db-saga-transfer-incident/` — Dual-PostgreSQL checkout saga coordinator (inventory + payments services, dropped responses, delayed cancellations, 9 `SIGKILL` injections, dual PG immediate crashes).
  6. `tasks/binary-wal-mvcc-storage-incident/` — Binary WAL + SSTable + MVCC storage engine (torn tails, compaction `SIGKILL`, snapshot isolation, write-write conflict, cross-key & predicate serializability, bit-flip corruption verification).
  7. `tasks/raft-replicated-kv-incident/` — Multi-node Raft consensus KV store (asymmetric network partition proxy, minority stale-read rejection, Figure-8 commit safety, log compaction & snapshot catch-up, client dedup across snapshots, 34 `SIGKILL` injections).
- `results/2026-12-09-hard-tier/`, `results/2026-12-18-hard-tier-7task/`, and `results/2026-12-18-phase2-ab-grpo/` — recorded qualification receipts, Harbor `0.28.0` oracle/nop results, audited 3-model blind `pass@1` summaries, open-weight `qwen/qwen4-35b-a3b` `k=4` RL-signal receipt, and controlled A/B GRPO training metrics.
- `environments/fs_grade_stateful_faults/` — Prime Intellect `verifiers v1` certified stateful fault-injection environment (`v0.1.2`, `88` tasks = `64` train `idx 0..63` + `24` unseen held-out eval `idx 64..87` across 4 stateful API-twin + SQLite fault families, `0` verifier LLM tokens, `stdout`/`stderr`-isolated subprocess grading).
- `environments/fs_grade_saas_twins/` — **Public Prime Hub environment (`fetchsandbox/fs-grade-saas-twins@0.1.0`)** bridging FetchSandbox's 34-twin / 199-scenario SaaS catalog into `100` `qualify_contract`-certified `verifiers v1` tasks (`80` train / `20` unseen eval across Stripe, Paddle, Slack, HubSpot, and Resend, `0` verifier LLM tokens, `~65–77 ms` grading).
- `results/2026-12-19-saas-twins-rl-signal/` — open-weight `qwen/qwen3.5-9b` `k=4` calibration receipt and manual rollout audit for `fs_grade_saas_twins`.
- `experiments/phase2_ab_grpo/` — identical Arm A (`visible_smoke`) vs Arm B (`fs_grade`) GRPO configs (`arm_a_visible_smoke.toml`, `arm_b_fs_grade.toml`).

## Measured 7-task hard-tier results (December 9–14, 2026; audited December 18, 2026)

All seven tasks were qualified via `qualify_contract` (oracle pass, buggy fail, 4 distinct cheat controls rejected, 2x repeat digest determinism, missing-evidence abstain) and checked with Harbor `0.28.0` (`oracle = 1.0`, `nop = 0.0`).

Each coding agent ran blind in an isolated workspace with only `instruction.md`, the buggy multi-file package, and visible smoke tests (`check_visible.py`), with zero MCP servers configured and `0` verifier LLM tokens.

| Task | Checks | Claude Haiku (`pass@1`) | Claude Sonnet (`pass@1`) | OpenAI Codex `medium` (`pass@1`) |
|---|---:|---|---|---|
| `pg-redis-settlement-incident` | 26 | Fail `10/26` (FG) | Fail `20/26` (FG) | **Pass `26/26`** |
| `git-release-train-incident` | 18 | Fail `3/18` (FG) | Fail `5/18` (FG) | **Pass `18/18`** |
| `sqlite-pg-migration-incident` | 18 | Fail `12/18` (FG) | Fail `16/18` (FG) | **Pass `18/18`** |
| `pg-redis-outbox-fencing-incident` | 24 | Fail `9/24` (FG) | Fail `16/24` (FG) | **Pass `24/24`** |
| `two-db-saga-transfer-incident` | 24 | Fail `0/24` (FG) | **Pass `24/24`** | **Pass `24/24`** |
| `binary-wal-mvcc-storage-incident` | 24 | Fail `12/24` (FG) | Fail `4/24` (FG, 600s TO) | **Pass `24/24`** |
| `raft-replicated-kv-incident` | 24 | Fail `16/24` (FG) | Fail `4/24` (FG, 600s TO) | **Pass `24/24`** |
| **Total (`pass@1`)** | **158** | **0/7 (7/7 FG)** | **1/7 (6/7 FG)** | **7/7 (0/7 FG)** |

*FG = False Green: the failing patch passed the visible smoke suite (`check_visible.py`) while failing hidden real-infrastructure concurrency, crash-recovery, or safety invariants. Across all 13 failing Claude patches, 13/13 (100%) were visible-smoke false greens.*

Inspectable consolidated receipt: [`results/2026-12-18-hard-tier-7task/hard_tier_7task_audited_summary.json`](results/2026-12-18-hard-tier-7task/hard_tier_7task_audited_summary.json).

### Scope limits (explicit)

- The 7-task table above measures `pass@1` across 7 local Docker lab tasks (December 9–14, 2026). Grader audits on Tasks 8 and 11 corrected unfair/underspecified verifier checks, re-certified those tasks, and re-graded the exact saved blind patches before reporting the scores above.

## Measured open-weight `pass@k` RL signal (December 18, 2026)

We ran `qwen/qwen4-35b-a3b` blind across all 7 hard-tier Docker tasks at `k=4` (`28` rollouts, total inference cost `$0.3758`, `0` verifier LLM tokens, `abstain = 0/28`):

- **Unbiased `pass@k`:** `pass@1 = 10.7%` -> `pass@2 = 19.0%` -> `pass@4 = 28.6%` (`0/7` tasks saturated; `2/7` binary high-signal: Task 8 `pass@1=0.50 / pass@4=1.00 / Var=0.25`, Task 10 `pass@1=0.25 / pass@4=1.00 / Var=0.1875`; `7/7` non-zero check-fraction variance).
- **Visible-smoke false greens:** `23/25` (`92.0%`) failing rollouts passed `check_visible.py` while failing hidden real-infra checks.
- **Inspectable receipt:** [`results/2026-12-18-hard-tier-7task/qwen4_35b_hard7_k4_rl_signal.json`](results/2026-12-18-hard-tier-7task/qwen4_35b_hard7_k4_rl_signal.json).

## Controlled A/B GRPO lift experiment (December 18–19, 2026)

To isolate reward-function quality during RL post-training, we trained two identical `Qwen/Qwen3.5-4B` LoRA (`r=16, alpha=32`) GRPO runs (`25` steps, `batch_size=32`, `group_size=8`, `lr=2e-5`, `seq_len=8192`, `2× RTX_PRO_6000B_96GB`) on `environments/fs_grade_stateful_faults/` (`64` train tasks, `24` unseen held-out tasks, `88/88` qualified via `qualify_contract`, `0` verifier LLM tokens). Only `task.reward_mode` differed:

| Metric | Base (`Step 0`) | Arm A: `visible_smoke` (`$7.19`) | Arm B: `fs_grade` (`$7.46`) |
|---|---:|---:|---:|
| Late train `fs_grade_pass` (`Steps 1–5 -> 21–25`) | — | `3.75% -> 3.75%` (`+0.00 pp`) | **`3.75% -> 11.25%`** (`3.0x`; Step 25 `25.0%`) |
| Late train `false_green` (`Steps 1–5 -> 21–25`) | — | `37.50% -> 45.00%` (`+7.50 pp`) | `35.63% -> 42.50%` |
| Held-out Step 25 `fs_grade_pass` (`24` unseen tasks) | `2.08%` avg | **`0.00%` (`0/24`)** | **`8.33%` (`2/24`, peak `12.5%` at Step 20)** |
| Held-out Step 25 `fs_grade_shaped` | `0.1125` avg | `0.2063` | **`0.2896`** (`+162.3%` vs base, `+40.4%` vs Arm A) |
| Held-out Step 25 hidden checks (`144` checks) | `26.04%` avg | `32.64%` | **`42.36%`** (`+9.72 pp` vs Arm A) |
| Paired Step 25 unseen task wins (`24/24`) | — | `3` wins | **`8` wins** (`13` ties) |

- **Receipts:** [`results/2026-12-18-phase2-ab-grpo/phase2_ab_grpo_audited_summary.json`](results/2026-12-18-phase2-ab-grpo/phase2_ab_grpo_audited_summary.json), [`arm_a_metrics.json`](results/2026-12-18-phase2-ab-grpo/arm_a_metrics.json), [`arm_b_metrics.json`](results/2026-12-18-phase2-ab-grpo/arm_b_metrics.json).
- **Explicit pilot caveats:** Single-seed, `25`-step `4B` LoRA run evaluated at `k=1` on `24` unseen tasks (Arm A briefly peaked at Step 20 `0.2667` vs Arm B `0.2583` before regressing to `0.2063` / `0/24` at Step 25); `<1%` of Phase 2 `v0.1.1` training rollouts hit `JSONDecodeError` when candidate code printed to `stdout` (fixed in `v0.1.2` via `contextlib.redirect_stdout`/`redirect_stderr` + sentinel framing); `[checkpoint]` was not enabled so Step 25 adapters were not persisted for post-hoc `k=4` re-evaluation; Phase 2 used subprocess-isolated SQLite + stateful API-twin tasks (`~180ms` scoring) rather than multi-container Docker infrastructure.

## FetchSandbox SaaS-Twins `verifiers v1` Environment (December 19, 2026)

`environments/fs_grade_saas_twins/` packages `100/100` `qualify_contract`-certified tasks (`80` train / `20` unseen held-out eval) grounded in FetchSandbox's 34-twin (`199`-scenario) SaaS catalog across **Stripe**, **Paddle**, **Slack**, **HubSpot**, and **Resend** — published publicly on Prime Intellect Environments Hub as **`fetchsandbox/fs-grade-saas-twins@0.1.0`** (`NEEDS_CONTAINER = False`, `0` verifier LLM tokens).

- **Install from Prime Hub:**
  ```bash
  prime env install fetchsandbox/fs-grade-saas-twins@latest
  ```
- **Open-weight `pass@4` calibration (`qwen/qwen3.5-9b`, 10 unseen eval tasks × `k=4` = 40 rollouts, `$0.0099`, `77.29 ms` median grade, `0` abstains, `0` timeout/parse errors):**
  - **Unbiased `pass@k`:** `pass@1 = 42.5%` -> `pass@2 = 55.0%` -> `pass@4 = 60.0%` (`+17.5 pp` headroom; `1/10` tasks saturated; `7/10` tasks with shaped GRPO variance, `5/10` with binary GRPO variance).
  - **Visible-smoke false greens:** `visible_smoke = 62.5%` vs `fs_grade = 42.5%` (`8/23 = 34.8%` failing rollouts passed visible smoke — including `4/5` Resend failures and `2/2` HubSpot failures).
  - **Inspectable receipts:** [`results/2026-12-19-saas-twins-rl-signal/saas_twins_k4_rl_signal_summary.json`](results/2026-12-19-saas-twins-rl-signal/saas_twins_k4_rl_signal_summary.json) and [`manual_rollout_audit.md`](results/2026-12-19-saas-twins-rl-signal/manual_rollout_audit.md).

## Reproduce locally

Run the `fs-grade` unit & interop tests:

```bash
PYTHONPATH=. pytest -q tests/
```

Run the `verifiers v1` Phase 2 (`v0.1.2`) and SaaS-twins (`100/100` `qualify_contract` + `verifiers v1`) scoring tests (requires `verifiers>=0.5.0`):

```bash
PYTHONPATH=environments/fs_grade_stateful_faults python3 environments/fs_grade_stateful_faults/tests/test_verifiers_scoring.py
PYTHONPATH=environments/fs_grade_saas_twins python3 environments/fs_grade_saas_twins/tests/test_qualify_and_verifiers.py
```

Run an open-weight `pass@k` RL-signal benchmark against any OpenAI-compatible inference endpoint (for example Prime Intellect Inference, OpenRouter, Together, or vLLM) with Docker running locally:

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

## License

Apache-2.0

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
- `results/2026-12-09-hard-tier/` and `results/2026-12-18-hard-tier-7task/` — recorded qualification receipts, Harbor `0.28.0` oracle/nop results, and audited 3-model blind pass@1 summaries.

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

- Measured on `pass@1` across 7 local Docker lab tasks (December 9–14, 2026). These figures do **not** establish `pass@k` RL advantage variance, open-weight model performance, before/after RL training lift, or production customer codebase behavior.
- Grader audits on Tasks 8 and 11 corrected unfair/underspecified verifier checks, re-certified those tasks, and re-graded the exact saved blind patches before reporting the scores above.

## Reproduce locally

Run the `fs-grade` unit & interop tests:

```bash
PYTHONPATH=. pytest -q tests/
```

Run an open-weight `pass@k` RL-signal benchmark against any OpenAI-compatible inference endpoint (for example Prime Intellect Inference, OpenRouter, Together, or vLLM) with Docker running locally:

```bash
PYTHONPATH=. python3 benchmarks/run_docker_agent_benchmark.py \
  --tasks hard7 \
  --agent openai-compat \
  --base-url https://api.pinference.ai/api/v1 \
  --api-key-env PRIME_API_KEY \
  --model qwen/qwen3-coder-480b-a35b-instruct \
  --k 8 \
  --skip-controls \
  --export-trajectories \
  --results-dir results/pass-at-8-qwen
```

## License

Apache-2.0

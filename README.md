# fs-grade

Deterministic, zero-LLM-token grading, 5-control task qualification, and Harbor `0.28.0` separate-container verifiers for stateful multi-file coding-agent tasks.

Part of [FetchSandbox](https://fetchsandbox.com) ([MCP setup](https://fetchsandbox.com/mcp)).

## What this repo contains

- `fs_grade/` — pure-stdlib grading kernel (`ContractSpec`, `grade`, `qualify_contract`, HMAC hidden-seed derivation) and Harbor / OpenEnv / Verifiers adapters.
- `tests/` — core kernel, adapter, and qualification unit tests.
- `tasks/` — three certified multi-file, symptom-only incident tasks with real infrastructure fault injection (separate agent and verifier Docker images):
  1. `tasks/pg-redis-settlement-incident/` — PostgreSQL 17 + Redis 7 settlement service (raw-TCP RESP fault proxy, concurrent overdraft/deadlock races, `SIGKILL`, `pg_ctl -m immediate` crash/restart).
  2. `tasks/git-release-train-incident/` — Git/CI release-train publisher (bare origin, concurrent publish races, mid-verify hotfix push, tag immutability, `SIGKILL` + stale `.git/index.lock`, non-destructive rollback).
  3. `tasks/sqlite-pg-migration-incident/` — Dual-backend SQLite + PostgreSQL 17 schema migrator (concurrent apply serialization, `SIGKILL` mid-migration, history-preserving rollback, transactional multi-statement DDL, schema/history replay verification).
- `results/2026-12-09-hard-tier/` — recorded qualification receipts, Harbor `0.28.0` oracle/nop results, and 3-model blind evaluation summaries.

## Measured 3-task hard-tier results (December 9–10, 2026)

All three tasks were qualified via `qualify_contract` (oracle pass, buggy fail, 4 distinct cheat controls rejected, 2x repeat digest determinism, missing-evidence abstain) and checked with Harbor `0.28.0` (`oracle = 1.0`, `nop = 0.0`).

Each coding agent ran blind in an isolated workspace with only `instruction.md`, the buggy multi-file package, and visible smoke tests (`check_visible.py`), with zero MCP servers configured and `0` verifier LLM tokens.

| Task | Qualification | Harbor Oracle / Nop | Claude Haiku | Claude Sonnet | OpenAI Codex (`medium`) |
|---|---|---|---|---|---|
| `pg-redis-settlement-incident` | certified | `1.0 / 0.0` | Failed `10/26` (passed smoke) | Failed `20/26` (passed smoke) | **Passed `26/26`** |
| `git-release-train-incident` | certified | `1.0 / 0.0` | Failed `3/18` (passed smoke) | Failed `5/18` (passed smoke) | **Passed `18/18`** |
| `sqlite-pg-migration-incident` | certified | `1.0 / 0.0` | Failed `12/18` (passed smoke) | Failed `16/18` (passed smoke) | **Passed `18/18`** |
| **Total (pass@1)** | **3/3 certified** | **3/3 clean** | **0/3 (3/3 false green)** | **0/3 (3/3 false green)** | **3/3 (0/3 false green)** |

Every failing Claude patch passed the visible smoke suite while failing hidden concurrency, crash-recovery, or schema-integrity checks:

- **Settlement (`pg-redis-settlement-incident`)**: Sonnet left a PostgreSQL `EvalPlanQual` concurrent batch-closing bug.
- **Release train (`git-release-train-incident`)**: Sonnet used a non-blocking lock (`LockError` on contention instead of serialization), did not retry/re-merge on mid-verify hotfix push, and broke idempotent republish.
- **Migrator (`sqlite-pg-migration-incident`)**: Sonnet's `verify` checked history rows and a marker file without inspecting the live database schema, missing deleted/orphan tables.

Inspectable receipts live under [`results/2026-12-09-hard-tier/hard_tier_3task_summary.json`](results/2026-12-09-hard-tier/hard_tier_3task_summary.json).

### Audit note & scope limits

- **Grader contract audit**: During pre-publication review of `sqlite-pg-migration-incident`, an initial Codex failure (`16/18`) traced to an unfair cross-directory test in the grader rather than a bug in Codex's patch. The test and oracle `verify.py` were fixed, Task 8 was re-certified, Harbor oracle/nop was re-run, and all three saved blind patches were re-graded on the fixed contract (`Codex 18/18`, `Sonnet 16/18`, `Haiku 12/18`).
- **Limits**: Measured on `pass@1` across 3 local lab tasks on one date (December 9–10, 2026). These numbers do not measure general model quality, multi-attempt `pass@k`, or production customer codebases.

## Reproduce locally

Run the core `fs-grade` unit tests:

```bash
PYTHONPATH=. pytest -q tests/
```

Build and run the 5-control qualification gate for a task (example: `git-release-train-incident`):

```bash
docker build -f tasks/git-release-train-incident/environment/Dockerfile -t fs-grade/git-release-train-agent:v0.1 .
docker build -f tasks/git-release-train-incident/tests/Dockerfile -t fs-grade/git-release-train-verifier:v0.1 .
docker run --rm fs-grade/git-release-train-agent:v0.1 python3 /app/check_visible.py /app/release_train
docker run --rm fs-grade/git-release-train-verifier:v0.1 /verifier/test.sh --qualify --hidden-seed-salt replace-with-16plus-char-salt
```

Run Harbor `0.28.0` oracle and nop baselines (requires `harbor==0.28.0` and Docker):

```bash
harbor run -p tasks/git-release-train-incident -a oracle
harbor run -p tasks/git-release-train-incident -a nop
```

The same build / qualify / Harbor commands apply to `tasks/pg-redis-settlement-incident` and `tasks/sqlite-pg-migration-incident`.

## License

Apache-2.0

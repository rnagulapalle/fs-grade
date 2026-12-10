# Incident Ticket INC-4819: Payment Settlement & Reconciliation Discrepancies

## Service Overview

`/app/settlement_svc` is a Python payment-settlement service backed by PostgreSQL (`DATABASE_URL`) and Redis (`REDIS_URL`).

Public CLI (`python3 -m settlement_svc.cli`):

- `init-db` — Initialize schema idempotently.
- `seed-account --account-id ID --balance-cents N` — Create or seed an account with initial balance `N` (integer cents).
- `submit --client-ref REF --from-account A --to-account B --amount-cents N` — Accept a transfer request and enqueue it for settlement. Prints JSON containing `transfer_id`, `client_ref`, and `status`. Exits non-zero on invalid or rejected requests (e.g., insufficient available funds).
- `run-worker --consumer NAME --max-messages N [--reclaim-idle-ms MS] [--block-ms MS]` — Consume settlement events and settle transfers into the ledger. Prints JSON summary.
- `reconcile [--reclaim-idle-ms MS]` — Recover pending/interrupted work so the ledger and stream converge cleanly. Prints JSON summary.
- `close-batch --batch-key KEY` — Seal all settled, unbatched transfers into a settlement batch. Prints JSON containing `batch_id`, `batch_key`, `transfer_count`, and `total_cents`.
- `audit` — Inspect database state and print JSON with:
  - `ok` (bool)
  - `total_balance_cents` (int)
  - `initial_balance_cents` (int)
  - `negative_accounts` (int)
  - `duplicate_ledger_transfers` (int)
  - `unsettled_transfers` (int)
  - `double_batched_transfers` (int)
  - `orphaned_outbox_events` (int)
  - `balance_drift_accounts` (int)

Existing smoke tests live in `tests/test_smoke.py` (`python3 check_visible.py` runs them against local PostgreSQL and Redis).

## Production Incident Report (INC-4819)

During last night's traffic burst — which coincided with worker OOM kills (`SIGKILL`), brief Redis connectivity interruptions, and an abrupt PostgreSQL primary restart — our nightly financial audit failed with four distinct classes of discrepancies:

1. **Overdrafts and concurrency failures:**
   - Concurrent transfers submitted from the same source account both succeeded even when their combined total exceeded the account balance, leaving accounts negative.
   - Concurrent opposite-direction transfers between the same pair of accounts failed with database deadlock errors (`40P01`) or lost balance updates.

2. **Duplicate charges and duplicate batching:**
   - Concurrent or retried `submit` requests carrying the same `client_ref` created multiple transfers instead of returning the original transfer idempotently.
   - Redelivered or racing settlement events applied duplicate ledger postings and shifted account balances more than once.
   - Concurrent `close-batch` invocations placed the same settled transfer into multiple batches or included unsettled transfers.

3. **Lost and ghost settlements across crashes:**
   - Transfers committed right as Redis became briefly unavailable or a submitter died never settled, even after running `reconcile` and starting a new worker.
   - A rejected transfer still produced a stream event that later interfered with settlement.
   - When a worker process was killed mid-flight (`SIGKILL`) or PostgreSQL restarted abruptly, transfers were either dropped permanently or stayed stuck in `PENDING` even after a replacement worker and `reconcile` ran.

4. **Conservation and audit drift:**
   - Total system balance (`sum(accounts.balance_cents)`) drifted away from total initial seeded capital (`sum(accounts.initial_balance_cents)`).
   - Individual account balances diverged from `initial_balance_cents + settled_credits - settled_debits`.

## Task

Investigate `settlement_svc/` and fix the underlying defects so the service upholds all financial conservation, concurrency, idempotency, batch-exclusivity, and crash-recovery invariants without breaking the CLI interface or existing smoke tests.

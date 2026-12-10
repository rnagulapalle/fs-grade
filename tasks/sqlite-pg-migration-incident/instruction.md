# Incident Ticket INC-5220: Schema Migration Corruption, Partial Apply & Broken Rollbacks

## Service Overview

`/app/migrator` is a Python schema-migration tool that applies ordered SQL migrations against either SQLite or PostgreSQL, tracks applied revisions in a `schema_migrations` table, and supports atomic forward apply / rollback of the latest revision.

Public CLI (`python3 -m migrator.cli`):

- `init --db-url URL` — Initialize the destination database and ensure the `schema_migrations` tracking table exists. Prints JSON `{"ok": true}`.
- `status --db-url URL --migrations-dir DIR` — Print JSON with `applied` (list of applied revision ids in order) and `pending` (list of not-yet-applied revision ids discovered under `--migrations-dir`).
- `apply --db-url URL --migrations-dir DIR [--target REV]` — Apply all pending migrations up to optional `--target` revision. Each revision directory under `--migrations-dir` contains `up.sql` and `down.sql`. Prints JSON with `applied` (list of revision ids newly applied this run) and `current`. Exits non-zero on SQL failure.
- `rollback --db-url URL --migrations-dir DIR [--steps N]` — Roll back the most recent `N` applied revisions (default `1`) using each revision's `down.sql`. Prints JSON with `rolled_back` and `current`. Exits non-zero on SQL failure or if fewer than `N` revisions are applied.
- `verify --db-url URL --migrations-dir DIR` — Independently verify that:
  1. `schema_migrations` matches the live schema state implied by the applied revisions, and
  2. no half-applied revision artifacts remain.
  Prints JSON with `ok` (bool) and `errors` (list[str]); exits `0` iff `ok` is `true`.

Migration directories are named `{revision_id}_{slug}/` and contain `up.sql` / `down.sql`. Revision ids are lexicographically ordered. Existing smoke tests live in `tests/test_smoke.py` (`python3 check_visible.py` runs them against ephemeral SQLite and PostgreSQL databases).

## Production Incident Report (INC-5220)

During last night's dual-database cutover — concurrent migration jobs against the same SQLite file and PostgreSQL primary, an abrupt process kill (`SIGKILL`) mid-migration, and an emergency rollback window — our schema audit failed with four production defects:

1. **Concurrent apply races:**
   - Two overlapping `apply` processes both claimed the same pending revision, applied overlapping DDL, or left `schema_migrations` with duplicate / out-of-order rows.
2. **Partial apply after crash:**
   - When a migrator process was killed (`SIGKILL`) mid-`up.sql`, the destination retained half-applied DDL (e.g. a created table without its accompanying index / column), while `schema_migrations` either falsely recorded the revision as applied or left the database wedged so subsequent `apply` / `rollback` / `verify` calls failed permanently.
3. **Broken or destructive rollback:**
   - `rollback` failed to restore the previous schema, deleted migration history it should have preserved, or left `schema_migrations` pointing at a revision whose objects no longer matched the live schema.
4. **SQLite vs PostgreSQL divergence & false-green verify:**
   - The same migration sequence left SQLite and PostgreSQL in observably different schemas (missing indexes, wrong nullability, or leftover temp objects).
   - `verify` reported `ok: true` despite half-applied revisions, duplicate migration rows, or schema/history mismatch.

## Task

Investigate `migrator/` and fix the underlying defects so the service upholds all concurrency, crash-recovery, rollback, dual-backend, and schema/history integrity invariants without breaking the CLI or existing smoke tests.

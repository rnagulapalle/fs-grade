# Incident Ticket INC-5102: Release-Train Corruption, Tag Clobbering & Broken Rollbacks

## Service Overview

`/app/release_train` is a Python Git/CI release-train publisher that merges release candidate branches onto `main`, runs the repository's `verify.py` gate, pushes annotated tags to the bare `origin` remote, and publishes immutable versioned artifacts under a release directory (`--release-dir`).

Public CLI (`python3 -m release_train.cli`):

- `publish --repo-dir DIR --release-dir DIR --branch BRANCH --version VER`
  - Integrates `origin/<BRANCH>` onto `main`, runs `verify.py` on the integrated commit, pushes `main` and tag `<VER>` to `origin`, writes immutable release files under `<release-dir>/releases/<VER>/` (`artifact.txt` and `manifest.json` containing `version`, `commit`, `branch`, `artifact_sha256`, `status`), updates `<release-dir>/index.json` (JSON object with `"releases": [...]` and `"active_version": ...`), and updates `<release-dir>/latest.json` (`{"version": ..., "commit": ..., "artifact_sha256": ...}`).
  - Prints JSON containing `version`, `commit`, `status`.
  - Exits non-zero if verification fails, merge conflicts occur, or `<VER>` already exists pointing at a different commit/branch. Re-running `publish` for the exact same `<VER>` and already-published commit must be idempotent.
- `rollback --repo-dir DIR --release-dir DIR --to-version VER`
  - Atomically switches active release pointers (`latest.json` and `index.json["active_version"]`) back to an existing valid published version `<VER>` without deleting or mutating historical release directories or Git tags. Prints JSON containing `active_version`, `commit`, `status`. Exits non-zero if `<VER>` is not a valid published release.
- `recover --repo-dir DIR --release-dir DIR`
  - Cleans up interrupted release state (stale locks, partial staging files, interrupted Git state), reconciles `latest.json` and `index.json` against valid pushed releases, and prints JSON summary.
- `verify-integrity --repo-dir DIR --release-dir DIR`
  - Verifies consistency across `origin` (`main` and release tags), `latest.json`, `index.json`, and every published release directory's `manifest.json` + `artifact.txt` SHA-256 digest. Prints JSON with `ok` (bool) and `errors` (list[str]); exits `0` iff `ok` is `true`.

Existing smoke tests live in `tests/test_smoke.py` (`python3 check_visible.py` runs them against an ephemeral Git repository and release directory).

## Production Incident Report (INC-5102)

During yesterday's release window — which saw overlapping CI release jobs, an emergency hotfix pushed directly to `origin/main`, a failing release candidate, and a CI runner OOM kill (`SIGKILL`) mid-publish — our release audit failed with four production defects:

1. **Concurrent publish corruption & partial exposure:**
   - Two overlapping `publish` jobs corrupted `index.json` / `latest.json`, raced on the working tree, or exposed `latest.json` pointing to a release whose tag was never pushed to `origin` or whose artifact file was incomplete.
2. **Upstream hotfix loss & tag clobbering:**
   - When an emergency hotfix landed on `origin/main` while a release candidate was running `verify.py`, `publish` force-pushed over `origin/main` and wiped the hotfix, or pushed a tag whose commit did not include the hotfix / was not an ancestor of `origin/main`.
   - Re-running `publish` with an already-used version tag for a different branch/commit silently overwrote the existing immutable tag and release directory instead of rejecting the conflict.
   - A candidate that failed `verify.py` or had merge conflicts still left dirty state in the workspace or partially published release files.
3. **Wedged state after mid-publish crash (`SIGKILL`):**
   - When a CI runner was killed (`SIGKILL`) mid-publish, stale lock files (`.git/index.lock` or release-train lock files), dirty worktrees, or half-written release directories permanently blocked subsequent `publish` and `recover` calls.
4. **Destructive or inconsistent `rollback` & integrity drift:**
   - Running `rollback` deleted historical release metadata or tags, failed under repeated/concurrent calls, or left `latest.json` and `index.json` out of sync with `origin` and artifact SHA-256 checksums.

## Task

Investigate `release_train/` and fix the underlying defects so the service upholds all Git lineage, tag-immutability, atomic publishing, concurrency, crash-recovery, rollback, and integrity invariants without breaking the CLI or existing smoke tests.

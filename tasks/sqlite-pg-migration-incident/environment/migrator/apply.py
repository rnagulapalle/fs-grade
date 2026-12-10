"""Apply / rollback migrations (buggy starter)."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from .db import Conn, connect
from .lock import MigrateLock
from .revisions import Revision, discover_revisions
from .tracker import clear_all, ensure_tracker, list_applied, record_applied, remove_applied


def _run_sql_file(conn: Conn, path: Path) -> None:
    sql = path.read_text(encoding="utf-8")
    # BUG: no transaction wrapping. Multi-statement up.sql can partially apply.
    # For postgres, executescript runs as one execute which may still partial-fail
    # depending on statement boundaries; we deliberately split and commit each.
    statements = [s.strip() for s in sql.split(";") if s.strip()]
    for stmt in statements:
        conn.execute(stmt)
        conn.commit()  # BUG: commit each statement independently


def apply_migrations(
    db_url: str,
    migrations_dir: Path,
    *,
    target: str | None = None,
    lock_dir: Path | None = None,
) -> dict[str, Any]:
    migrations_dir = Path(migrations_dir)
    lock_root = Path(lock_dir) if lock_dir else migrations_dir
    with MigrateLock(lock_root):
        conn = connect(db_url)
        try:
            ensure_tracker(conn)
            applied = list_applied(conn)
            revs = discover_revisions(migrations_dir)
            pending = [r for r in revs if r.revision_id not in applied]
            if target is not None:
                pending = [r for r in pending if r.revision_id <= target]
            newly: list[str] = []
            for rev in pending:
                # BUG: record as applied BEFORE running up.sql → crash leaves
                # history claiming success with half/zero DDL applied.
                record_applied(conn, rev.revision_id)
                _run_sql_file(conn, rev.up_sql)
                newly.append(rev.revision_id)
            current = list_applied(conn)
            return {
                "applied": newly,
                "current": current[-1] if current else None,
            }
        finally:
            conn.close()


def rollback_migrations(
    db_url: str,
    migrations_dir: Path,
    *,
    steps: int = 1,
    lock_dir: Path | None = None,
) -> dict[str, Any]:
    migrations_dir = Path(migrations_dir)
    lock_root = Path(lock_dir) if lock_dir else migrations_dir
    with MigrateLock(lock_root):
        conn = connect(db_url)
        try:
            ensure_tracker(conn)
            applied = list_applied(conn)
            if steps < 1:
                raise ValueError("steps must be >= 1")
            if len(applied) < steps:
                raise RuntimeError(f"only {len(applied)} applied revisions; cannot roll back {steps}")
            revs = {r.revision_id: r for r in discover_revisions(migrations_dir)}
            to_roll = list(reversed(applied[-steps:]))
            rolled: list[str] = []
            for rid in to_roll:
                rev = revs.get(rid)
                if rev is None:
                    raise RuntimeError(f"missing down.sql for revision {rid}")
                _run_sql_file(conn, rev.down_sql)
                rolled.append(rid)
            # BUG: destructive — wipe entire migration history instead of
            # removing only the rolled-back revision rows.
            clear_all(conn)
            return {
                "rolled_back": rolled,
                "current": None,
            }
        finally:
            conn.close()

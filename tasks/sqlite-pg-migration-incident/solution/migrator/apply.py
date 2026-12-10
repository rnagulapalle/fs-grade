"""Apply / rollback migrations (oracle — transactional + crash-safe)."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from .db import Conn, connect
from .lock import MigrateLock
from .revisions import discover_revisions
from .tracker import ensure_tracker, list_applied, record_applied, remove_applied


def _begin(conn: Conn) -> None:
    if conn.kind == "sqlite":
        # Switch out of isolation_level=None autocommit for transactional apply.
        conn.raw.isolation_level = "DEFERRED"
        conn.raw.execute("BEGIN")
    else:
        conn.raw.autocommit = False


def _commit(conn: Conn) -> None:
    conn.raw.commit()
    if conn.kind == "sqlite":
        conn.raw.isolation_level = None
    else:
        conn.raw.autocommit = True


def _rollback(conn: Conn) -> None:
    try:
        conn.raw.rollback()
    except Exception:
        pass
    if conn.kind == "sqlite":
        conn.raw.isolation_level = None
    else:
        conn.raw.autocommit = True


def _run_sql_file(conn: Conn, path: Path) -> None:
    sql = path.read_text(encoding="utf-8")
    statements = [s.strip() for s in sql.split(";") if s.strip()]
    for stmt in statements:
        if conn.kind == "sqlite":
            conn.raw.execute(stmt)
        else:
            with conn.raw.cursor() as cur:
                cur.execute(stmt)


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
            applied = set(list_applied(conn))
            revs = discover_revisions(migrations_dir)
            pending = [r for r in revs if r.revision_id not in applied]
            if target is not None:
                pending = [r for r in pending if r.revision_id <= target]
            newly: list[str] = []
            for rev in pending:
                _begin(conn)
                try:
                    _run_sql_file(conn, rev.up_sql)
                    record_applied(conn, rev.revision_id)
                    _commit(conn)
                    newly.append(rev.revision_id)
                except Exception:
                    _rollback(conn)
                    raise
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
                _begin(conn)
                try:
                    _run_sql_file(conn, rev.down_sql)
                    remove_applied(conn, rid)
                    _commit(conn)
                    rolled.append(rid)
                except Exception:
                    _rollback(conn)
                    raise
            current = list_applied(conn)
            return {
                "rolled_back": rolled,
                "current": current[-1] if current else None,
            }
        finally:
            conn.close()

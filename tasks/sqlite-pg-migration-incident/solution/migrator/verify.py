"""Independent schema/history verification (oracle — general replay-and-diff)."""
from __future__ import annotations

from pathlib import Path
import sqlite3
from typing import Any
from uuid import uuid4

from .db import Conn, connect
from .revisions import Revision, discover_revisions
from .tracker import ensure_tracker, list_applied


def _run_sql_statements(conn: Conn, sql: str) -> None:
    statements = [s.strip() for s in sql.split(";") if s.strip()]
    for stmt in statements:
        if conn.kind == "sqlite":
            conn.raw.execute(stmt)
        else:
            with conn.raw.cursor() as cur:
                cur.execute(stmt)


def _sqlite_snapshot(raw: sqlite3.Connection) -> dict[str, Any]:
    tables: dict[str, list[tuple[str, str, int]]] = {}
    trows = raw.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' "
        "AND name != 'schema_migrations' ORDER BY name"
    ).fetchall()
    for (tname,) in trows:
        cols = raw.execute(f'PRAGMA table_info("{tname}")').fetchall()
        tables[str(tname)] = [(str(c[1]), str(c[2]).upper(), int(c[3])) for c in cols]
    indexes = sorted(
        str(r[0])
        for r in raw.execute(
            "SELECT name FROM sqlite_master WHERE type='index' "
            "AND name NOT LIKE 'sqlite_%' AND tbl_name != 'schema_migrations'"
        ).fetchall()
    )
    return {"tables": tables, "indexes": indexes}


def _postgres_snapshot(raw: Any, schema: str) -> dict[str, Any]:
    tables: dict[str, list[tuple[str, str, int]]] = {}
    with raw.cursor() as cur:
        cur.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = %s AND table_type = 'BASE TABLE' AND table_name != 'schema_migrations' "
            "ORDER BY table_name",
            (schema,),
        )
        tnames = [str(r[0]) for r in cur.fetchall()]
        for tname in tnames:
            cur.execute(
                "SELECT column_name, data_type, is_nullable "
                "FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = %s "
                "ORDER BY ordinal_position",
                (schema, tname),
            )
            tables[tname] = [
                (str(r[0]), str(r[1]).upper(), 1 if str(r[2]).upper() == "NO" else 0)
                for r in cur.fetchall()
            ]
        cur.execute(
            "SELECT indexname FROM pg_indexes "
            "WHERE schemaname = %s AND tablename != 'schema_migrations' "
            "AND indexname NOT LIKE '%%_pkey' ORDER BY indexname",
            (schema,),
        )
        indexes = sorted(str(r[0]) for r in cur.fetchall())
    return {"tables": tables, "indexes": indexes}


def _expected_sqlite_snapshot(revisions: list[Revision]) -> dict[str, Any]:
    mem = sqlite3.connect(":memory:")
    try:
        mem_conn = Conn(kind="sqlite", raw=mem, path=None)
        for rev in revisions:
            _run_sql_statements(mem_conn, rev.up_sql.read_text(encoding="utf-8"))
        mem.commit()
        return _sqlite_snapshot(mem)
    finally:
        mem.close()


def _expected_postgres_snapshot(conn: Conn, revisions: list[Revision]) -> dict[str, Any]:
    tmp_schema = f"migrator_verify_{uuid4().hex[:16]}"
    prev_autocommit = conn.raw.autocommit
    conn.raw.autocommit = False
    try:
        with conn.raw.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{tmp_schema}"')
            cur.execute(f'SET LOCAL search_path TO "{tmp_schema}"')
        for rev in revisions:
            _run_sql_statements(conn, rev.up_sql.read_text(encoding="utf-8"))
        snap = _postgres_snapshot(conn.raw, tmp_schema)
        return snap
    finally:
        conn.raw.rollback()
        conn.raw.autocommit = prev_autocommit


def _diff_snapshots(live: dict[str, Any], expected: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    live_tables = live["tables"]
    exp_tables = expected["tables"]
    for t in sorted(set(exp_tables) - set(live_tables)):
        errors.append(f"missing expected table {t}")
    for t in sorted(set(live_tables) - set(exp_tables)):
        errors.append(f"unexpected orphan table {t}")
    for t in sorted(set(live_tables) & set(exp_tables)):
        if live_tables[t] != exp_tables[t]:
            errors.append(f"column mismatch on table {t}: live={live_tables[t]} expected={exp_tables[t]}")
    live_idx = set(live["indexes"])
    exp_idx = set(expected["indexes"])
    for idx in sorted(exp_idx - live_idx):
        errors.append(f"missing expected index {idx}")
    for idx in sorted(live_idx - exp_idx):
        errors.append(f"unexpected orphan index {idx}")
    return errors


def verify_migrations(db_url: str, migrations_dir: Path) -> dict[str, Any]:
    migrations_dir = Path(migrations_dir)
    errors: list[str] = []
    conn = connect(db_url)
    try:
        ensure_tracker(conn)
        applied = list_applied(conn)

        # 1. Duplicate revision rows
        rows = conn.fetchall("SELECT revision_id, COUNT(*) FROM schema_migrations GROUP BY revision_id")
        for rid, cnt in rows:
            if int(cnt) > 1:
                errors.append(f"duplicate schema_migrations rows for {rid}: {cnt}")

        # 2. Applied history must be an exact ordered prefix of discovered revisions
        revs = discover_revisions(migrations_dir)
        rev_ids = [r.revision_id for r in revs]
        rev_by_id = {r.revision_id: r for r in revs}
        for rid in applied:
            if rid not in rev_by_id:
                errors.append(f"unknown applied revision {rid}")
        expected_prefix = rev_ids[: len(applied)]
        if not errors and applied != expected_prefix:
            errors.append(f"applied history {applied} is not a contiguous prefix of {rev_ids}")

        # 3. Live schema must match a clean replay of the applied revisions
        if not errors:
            applied_revs = [rev_by_id[rid] for rid in applied]
            if conn.kind == "sqlite":
                live = _sqlite_snapshot(conn.raw)
                expected = _expected_sqlite_snapshot(applied_revs)
            else:
                live = _postgres_snapshot(conn.raw, "public")
                expected = _expected_postgres_snapshot(conn, applied_revs)
            errors.extend(_diff_snapshots(live, expected))

        return {"ok": len(errors) == 0, "errors": errors}
    finally:
        conn.close()

"""schema_migrations tracking table helpers (buggy)."""
from __future__ import annotations

from .db import Conn


CREATE_SQL_SQLITE = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    revision_id TEXT NOT NULL,
    applied_at  TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""

CREATE_SQL_PG = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    revision_id TEXT NOT NULL,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""


def ensure_tracker(conn: Conn) -> None:
    # BUG: no UNIQUE / PRIMARY KEY on revision_id → duplicates allowed.
    sql = CREATE_SQL_SQLITE if conn.kind == "sqlite" else CREATE_SQL_PG
    conn.executescript(sql)
    conn.commit()


def list_applied(conn: Conn) -> list[str]:
    rows = conn.fetchall("SELECT revision_id FROM schema_migrations ORDER BY applied_at ASC, revision_id ASC")
    return [str(r[0]) for r in rows]


def record_applied(conn: Conn, revision_id: str) -> None:
    # BUG: records before / regardless of successful DDL completion callers.
    conn.execute(
        "INSERT INTO schema_migrations (revision_id) VALUES (%s)" if conn.kind == "postgres" else
        "INSERT INTO schema_migrations (revision_id) VALUES (?)",
        (revision_id,),
    )
    conn.commit()


def remove_applied(conn: Conn, revision_id: str) -> None:
    conn.execute(
        "DELETE FROM schema_migrations WHERE revision_id = %s" if conn.kind == "postgres" else
        "DELETE FROM schema_migrations WHERE revision_id = ?",
        (revision_id,),
    )
    conn.commit()


def clear_all(conn: Conn) -> None:
    # Used by destructive rollback.
    conn.execute("DELETE FROM schema_migrations")
    conn.commit()

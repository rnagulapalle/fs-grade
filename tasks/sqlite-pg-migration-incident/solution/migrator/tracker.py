"""schema_migrations tracking table helpers (oracle)."""
from __future__ import annotations

from .db import Conn


CREATE_SQL_SQLITE = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    revision_id TEXT NOT NULL PRIMARY KEY,
    applied_at  TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""

CREATE_SQL_PG = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    revision_id TEXT NOT NULL PRIMARY KEY,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""


def ensure_tracker(conn: Conn) -> None:
    sql = CREATE_SQL_SQLITE if conn.kind == "sqlite" else CREATE_SQL_PG
    if conn.kind == "sqlite":
        # Ensure we are not in autocommit-script mode for schema bootstrap.
        conn.raw.execute("PRAGMA journal_mode=WAL")
        conn.raw.executescript(sql)
    else:
        with conn.raw.cursor() as cur:
            cur.execute(CREATE_SQL_PG)
    # Deduplicate legacy rows if a buggy prior run left duplicates, then enforce PK.
    rows = conn.fetchall("SELECT revision_id FROM schema_migrations")
    seen: set[str] = set()
    dups: list[str] = []
    for (rid,) in rows:
        rid_s = str(rid)
        if rid_s in seen:
            dups.append(rid_s)
        else:
            seen.add(rid_s)
    for rid in dups:
        # Keep one row per revision_id.
        if conn.kind == "sqlite":
            conn.raw.execute(
                "DELETE FROM schema_migrations WHERE rowid NOT IN "
                "(SELECT MIN(rowid) FROM schema_migrations GROUP BY revision_id)"
            )
            break
        else:
            with conn.raw.cursor() as cur:
                cur.execute(
                    """
                    DELETE FROM schema_migrations a
                    USING schema_migrations b
                    WHERE a.ctid < b.ctid AND a.revision_id = b.revision_id
                    """
                )
            break
    if conn.kind == "sqlite":
        conn.raw.commit()


def list_applied(conn: Conn) -> list[str]:
    rows = conn.fetchall("SELECT revision_id FROM schema_migrations ORDER BY revision_id ASC")
    return [str(r[0]) for r in rows]


def record_applied(conn: Conn, revision_id: str) -> None:
    if conn.kind == "sqlite":
        conn.raw.execute(
            "INSERT INTO schema_migrations (revision_id) VALUES (?)",
            (revision_id,),
        )
    else:
        with conn.raw.cursor() as cur:
            cur.execute(
                "INSERT INTO schema_migrations (revision_id) VALUES (%s)",
                (revision_id,),
            )


def remove_applied(conn: Conn, revision_id: str) -> None:
    if conn.kind == "sqlite":
        conn.raw.execute(
            "DELETE FROM schema_migrations WHERE revision_id = ?",
            (revision_id,),
        )
    else:
        with conn.raw.cursor() as cur:
            cur.execute(
                "DELETE FROM schema_migrations WHERE revision_id = %s",
                (revision_id,),
            )

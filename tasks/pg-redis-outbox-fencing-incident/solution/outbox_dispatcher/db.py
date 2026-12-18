"""PostgreSQL connection helpers and schema setup."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row

SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"


def get_database_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise RuntimeError("DATABASE_URL environment variable is required")
    return url


def get_connection(*, autocommit: bool = False) -> psycopg.Connection[dict[str, Any]]:
    return psycopg.connect(get_database_url(), autocommit=autocommit, row_factory=dict_row)


def init_db() -> None:
    sql = SCHEMA_PATH.read_text(encoding="utf-8")
    with get_connection(autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()


def get_order_status(entity_id: str) -> dict[str, Any] | None:
    with get_connection(autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT entity_id, status, version, amount_cents,
                       delivered_status, delivered_version
                  FROM orders
                 WHERE entity_id = %s
                """,
                (entity_id,),
            )
            row = cur.fetchone()
            return dict(row) if row is not None else None

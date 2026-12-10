"""PostgreSQL connection and schema utilities."""
from __future__ import annotations

import os
from pathlib import Path
import psycopg
from psycopg.rows import dict_row

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def get_database_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise RuntimeError("DATABASE_URL is required")
    return url


def connect(*, autocommit: bool = False) -> psycopg.Connection:
    return psycopg.connect(get_database_url(), autocommit=autocommit, row_factory=dict_row)


def init_db() -> None:
    sql = SCHEMA_PATH.read_text(encoding="utf-8")
    with connect(autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)


def seed_account(account_id: str, balance_cents: int) -> dict:
    if balance_cents < 0:
        raise ValueError("balance_cents must be non-negative")
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO accounts (account_id, initial_balance_cents, balance_cents)
                VALUES (%s, %s, %s)
                ON CONFLICT (account_id) DO UPDATE
                SET initial_balance_cents = EXCLUDED.initial_balance_cents,
                    balance_cents = EXCLUDED.balance_cents,
                    updated_at = NOW()
                RETURNING account_id, initial_balance_cents, balance_cents
                """,
                (account_id, balance_cents, balance_cents),
            )
            row = cur.fetchone()
        conn.commit()
    return dict(row)

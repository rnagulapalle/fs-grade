"""Durable local SQLite WAL state store for the checkout coordinator."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import time

from .models import OrderItem, OrderRecord, TERMINAL_ORDER_STATUSES, parse_items


def _db_path() -> Path:
    raw = os.environ.get("COORDINATOR_DB_PATH", "").strip()
    if not raw:
        raise RuntimeError("COORDINATOR_DB_PATH is not set")
    return Path(raw)


def _connect() -> sqlite3.Connection:
    path = _db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA synchronous=FULL")
    return conn


def init_db() -> None:
    conn = _connect()
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                amount_cents INTEGER NOT NULL,
                items_json TEXT NOT NULL,
                status TEXT NOT NULL,
                reason TEXT,
                recovery_owner TEXT,
                recovery_until REAL NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def _row_to_record(row: sqlite3.Row) -> OrderRecord:
    items = tuple(parse_items(json.loads(str(row["items_json"]))))
    return OrderRecord(
        order_id=str(row["order_id"]),
        customer_id=str(row["customer_id"]),
        amount_cents=int(row["amount_cents"]),
        items=items,
        status=str(row["status"]),
        reason=str(row["reason"]) if row["reason"] is not None else None,
    )


def create_or_get_pending(
    order_id: str,
    customer_id: str,
    amount_cents: int,
    items: list[OrderItem],
) -> tuple[OrderRecord, bool]:
    items_json = json.dumps([it.to_dict() for it in items])
    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        if row is not None:
            conn.execute("COMMIT")
            return _row_to_record(row), False
        conn.execute(
            """
            INSERT INTO orders (order_id, customer_id, amount_cents, items_json, status, reason, updated_at)
            VALUES (?, ?, ?, ?, 'pending', NULL, CURRENT_TIMESTAMP)
            """,
            (order_id, customer_id, amount_cents, items_json),
        )
        row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        conn.execute("COMMIT")
        assert row is not None
        return _row_to_record(row), True
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def update_status(order_id: str, status: str, reason: str | None = None) -> OrderRecord | None:
    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        if row is None:
            conn.execute("COMMIT")
            return None
        cur_status = str(row["status"])
        if cur_status in TERMINAL_ORDER_STATUSES:
            conn.execute("COMMIT")
            return _row_to_record(row)
        conn.execute(
            """
            UPDATE orders
               SET status = ?,
                   reason = ?,
                   recovery_owner = CASE WHEN ? IN ('confirmed', 'aborted') THEN NULL ELSE recovery_owner END,
                   recovery_until = CASE WHEN ? IN ('confirmed', 'aborted') THEN 0 ELSE recovery_until END,
                   updated_at = CURRENT_TIMESTAMP
             WHERE order_id = ?
            """,
            (status, reason, status, status, order_id),
        )
        row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        conn.execute("COMMIT")
        return _row_to_record(row) if row is not None else None
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def claim_non_terminal_orders(owner: str, *, lease_sec: float = 15.0) -> list[OrderRecord]:
    now = time.time()
    until = now + lease_sec
    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        rows = conn.execute(
            """
            SELECT * FROM orders
             WHERE status NOT IN ('confirmed', 'aborted')
               AND (recovery_owner IS NULL OR recovery_owner = ? OR recovery_until <= ?)
             ORDER BY order_id
            """,
            (owner, now),
        ).fetchall()
        claimed: list[OrderRecord] = []
        for row in rows:
            oid = str(row["order_id"])
            conn.execute(
                """
                UPDATE orders
                   SET recovery_owner = ?,
                       recovery_until = ?,
                       updated_at = CURRENT_TIMESTAMP
                 WHERE order_id = ?
                """,
                (owner, until, oid),
            )
            claimed.append(_row_to_record(row))
        conn.execute("COMMIT")
        return claimed
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def release_claim(order_id: str, owner: str) -> None:
    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            UPDATE orders
               SET recovery_owner = NULL,
                   recovery_until = 0
             WHERE order_id = ? AND recovery_owner = ?
            """,
            (order_id, owner),
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def get_order(order_id: str) -> OrderRecord | None:
    conn = _connect()
    try:
        row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        return _row_to_record(row) if row is not None else None
    finally:
        conn.close()


def list_orders() -> list[OrderRecord]:
    conn = _connect()
    try:
        rows = conn.execute("SELECT * FROM orders ORDER BY order_id").fetchall()
        return [_row_to_record(r) for r in rows]
    finally:
        conn.close()

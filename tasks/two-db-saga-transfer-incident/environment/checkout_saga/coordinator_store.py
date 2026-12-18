"""Local SQLite state store for the checkout coordinator."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
from typing import Any

from .models import OrderItem, OrderRecord, parse_items


def _db_path() -> Path:
    raw = os.environ.get("COORDINATOR_DB_PATH", "").strip()
    if not raw:
        raise RuntimeError("COORDINATOR_DB_PATH is not set")
    return Path(raw)


def _connect() -> sqlite3.Connection:
    path = _db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=5.0)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with _connect() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                amount_cents INTEGER NOT NULL,
                items_json TEXT NOT NULL,
                status TEXT NOT NULL,
                reason TEXT,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        conn.commit()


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


def save_order(
    order_id: str,
    customer_id: str,
    amount_cents: int,
    items: list[OrderItem],
    status: str,
    reason: str | None = None,
) -> OrderRecord:
    items_json = json.dumps([it.to_dict() for it in items])
    with _connect() as conn:
        conn.execute(
            """
            INSERT INTO orders (order_id, customer_id, amount_cents, items_json, status, reason, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(order_id) DO UPDATE SET
                status = excluded.status,
                reason = excluded.reason,
                updated_at = CURRENT_TIMESTAMP
            """,
            (order_id, customer_id, amount_cents, items_json, status, reason),
        )
        conn.commit()
    return OrderRecord(
        order_id=order_id,
        customer_id=customer_id,
        amount_cents=amount_cents,
        items=tuple(items),
        status=status,
        reason=reason,
    )


def update_status(order_id: str, status: str, reason: str | None = None) -> None:
    with _connect() as conn:
        conn.execute(
            """
            UPDATE orders
               SET status = ?,
                   reason = ?,
                   updated_at = CURRENT_TIMESTAMP
             WHERE order_id = ?
            """,
            (status, reason, order_id),
        )
        conn.commit()


def get_order(order_id: str) -> OrderRecord | None:
    with _connect() as conn:
        row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
    if row is None:
        return None
    return _row_to_record(row)


def list_orders() -> list[OrderRecord]:
    with _connect() as conn:
        rows = conn.execute("SELECT * FROM orders ORDER BY order_id").fetchall()
    return [_row_to_record(r) for r in rows]


def list_orders_by_status(statuses: tuple[str, ...]) -> list[OrderRecord]:
    placeholders = ",".join("?" for _ in statuses)
    with _connect() as conn:
        rows = conn.execute(
            f"SELECT * FROM orders WHERE status IN ({placeholders}) ORDER BY order_id",
            statuses,
        ).fetchall()
    return [_row_to_record(r) for r in rows]

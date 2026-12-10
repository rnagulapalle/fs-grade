"""Batch closing, reconciliation, and ledger conservation audit."""
from __future__ import annotations

from .db import connect


def reconcile(*, reclaim_idle_ms: int = 5000) -> dict:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS cnt FROM transfers WHERE status = 'PENDING'")
            pending = int(cur.fetchone()["cnt"])
    return {
        "republished_outbox": 0,
        "reclaimed_messages": 0,
        "settled_transfers": 0,
        "remaining_pending": pending,
    }


def close_batch(batch_key: str) -> dict:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT t.transfer_id, t.amount_cents
                FROM transfers t
                LEFT JOIN batch_items bi ON bi.transfer_id = t.transfer_id
                WHERE bi.transfer_id IS NULL
                ORDER BY t.transfer_id
                """
            )
            items = cur.fetchall()
            total_cents = sum(int(r["amount_cents"]) for r in items)
            cur.execute(
                """
                INSERT INTO settlement_batches (batch_key, transfer_count, total_cents)
                VALUES (%s, %s, %s)
                RETURNING batch_id
                """,
                (batch_key, len(items), total_cents),
            )
            batch_id = int(cur.fetchone()["batch_id"])
            for row in items:
                cur.execute(
                    "INSERT INTO batch_items (batch_id, transfer_id, amount_cents) VALUES (%s, %s, %s)",
                    (batch_id, row["transfer_id"], int(row["amount_cents"])),
                )
        conn.commit()

    return {
        "batch_id": batch_id,
        "batch_key": batch_key,
        "transfer_count": len(items),
        "total_cents": total_cents,
    }


def audit() -> dict:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COALESCE(SUM(balance_cents), 0) AS total_balance,
                    COALESCE(SUM(initial_balance_cents), 0) AS initial_balance,
                    COUNT(*) FILTER (WHERE balance_cents < 0) AS negative_accounts
                FROM accounts
                """
            )
            bal = cur.fetchone()

            cur.execute(
                """
                SELECT COUNT(*) AS cnt FROM (
                    SELECT transfer_id
                    FROM ledger_entries
                    GROUP BY transfer_id
                    HAVING COUNT(*) <> 2
                       OR COUNT(*) FILTER (WHERE side = 'DEBIT') <> 1
                       OR COUNT(*) FILTER (WHERE side = 'CREDIT') <> 1
                ) bad
                """
            )
            dup_ledger = int(cur.fetchone()["cnt"])

            cur.execute("SELECT COUNT(*) AS cnt FROM transfers WHERE status <> 'SETTLED'")
            unsettled = int(cur.fetchone()["cnt"])

            cur.execute(
                """
                SELECT COUNT(*) AS cnt FROM (
                    SELECT transfer_id FROM batch_items GROUP BY transfer_id HAVING COUNT(*) > 1
                ) dup
                """
            )
            double_batched = int(cur.fetchone()["cnt"])

            cur.execute("SELECT COUNT(*) AS cnt FROM outbox_events WHERE NOT published")
            orphaned_outbox = int(cur.fetchone()["cnt"])

            cur.execute(
                """
                WITH ledger_delta AS (
                    SELECT
                        account_id,
                        COALESCE(SUM(CASE WHEN side = 'CREDIT' THEN amount_cents ELSE -amount_cents END), 0) AS delta
                    FROM ledger_entries
                    GROUP BY account_id
                )
                SELECT COUNT(*) AS cnt
                FROM accounts a
                LEFT JOIN ledger_delta ld ON ld.account_id = a.account_id
                WHERE a.balance_cents <> (a.initial_balance_cents + COALESCE(ld.delta, 0))
                """
            )
            drift_accounts = int(cur.fetchone()["cnt"])

    total_balance = int(bal["total_balance"])
    initial_balance = int(bal["initial_balance"])
    negative_accounts = int(bal["negative_accounts"])

    ok = (
        total_balance == initial_balance
        and negative_accounts == 0
        and dup_ledger == 0
        and unsettled == 0
        and double_batched == 0
        and orphaned_outbox == 0
        and drift_accounts == 0
    )
    return {
        "ok": ok,
        "total_balance_cents": total_balance,
        "initial_balance_cents": initial_balance,
        "negative_accounts": negative_accounts,
        "duplicate_ledger_transfers": dup_ledger,
        "unsettled_transfers": unsettled,
        "double_batched_transfers": double_batched,
        "orphaned_outbox_events": orphaned_outbox,
        "balance_drift_accounts": drift_accounts,
    }

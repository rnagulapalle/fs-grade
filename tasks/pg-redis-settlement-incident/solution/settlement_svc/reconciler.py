"""Crash recovery reconciler, atomic exclusive batch closing, and ledger conservation audit."""
from __future__ import annotations

import redis
from .db import connect
from .locks import get_redis
from .outbox import publish_pending_outbox
from .worker import run_worker, settle_transfer


def reconcile(*, reclaim_idle_ms: int = 5000) -> dict:
    rclient = get_redis()
    republished = 0
    reclaimed = 0
    settled = 0

    try:
        republished = publish_pending_outbox(rclient)
        wres = run_worker(
            "reconciler",
            max_messages=500,
            reclaim_idle_ms=reclaim_idle_ms,
            block_ms=50,
        )
        reclaimed = int(wres.get("reclaimed", 0))
        settled += int(wres.get("settled", 0))
    except redis.RedisError:
        pass

    # Belt-and-suspenders: settle any remaining PENDING transfers in PostgreSQL
    # (for instance, if a worker was killed after XACK or stream data was lost).
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT transfer_id FROM transfers WHERE status = 'PENDING' ORDER BY created_at, transfer_id")
            pending_ids = [r["transfer_id"] for r in cur.fetchall()]
        conn.commit()

    for tid in pending_ids:
        if settle_transfer(tid):
            settled += 1

    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS cnt FROM transfers WHERE status = 'PENDING'")
            remaining_pending = int(cur.fetchone()["cnt"])
        conn.commit()

    return {
        "republished_outbox": republished,
        "reclaimed_messages": reclaimed,
        "settled_transfers": settled,
        "remaining_pending": remaining_pending,
    }


def close_batch(batch_key: str) -> dict:
    with connect() as conn:
        with conn.cursor() as cur:
            # Serialize concurrent batch closers so each SETTLED transfer enters at most one batch
            cur.execute("SELECT pg_advisory_xact_lock(hashtext('settlement_close_batch'))")

            cur.execute(
                """
                SELECT batch_id, batch_key, transfer_count, total_cents
                FROM settlement_batches
                WHERE batch_key = %s
                """,
                (batch_key,),
            )
            existing = cur.fetchone()
            if existing is not None:
                conn.commit()
                return {
                    "batch_id": int(existing["batch_id"]),
                    "batch_key": existing["batch_key"],
                    "transfer_count": int(existing["transfer_count"]),
                    "total_cents": int(existing["total_cents"]),
                }

            cur.execute(
                """
                SELECT t.transfer_id, t.amount_cents
                FROM transfers t
                LEFT JOIN batch_items bi ON bi.transfer_id = t.transfer_id
                WHERE t.status = 'SETTLED' AND bi.transfer_id IS NULL
                ORDER BY t.transfer_id
                FOR UPDATE OF t
                """
            )
            items = cur.fetchall()
            cur.execute(
                """
                INSERT INTO settlement_batches (batch_key, transfer_count, total_cents)
                VALUES (%s, 0, 0)
                RETURNING batch_id
                """,
                (batch_key,),
            )
            batch_id = int(cur.fetchone()["batch_id"])

            inserted_count = 0
            total_cents = 0
            for row in items:
                cur.execute(
                    """
                    INSERT INTO batch_items (batch_id, transfer_id, amount_cents)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (transfer_id) DO NOTHING
                    RETURNING amount_cents
                    """,
                    (batch_id, row["transfer_id"], int(row["amount_cents"])),
                )
                ins = cur.fetchone()
                if ins is not None:
                    inserted_count += 1
                    total_cents += int(ins["amount_cents"])

            cur.execute(
                """
                UPDATE settlement_batches
                SET transfer_count = %s, total_cents = %s
                WHERE batch_id = %s
                """,
                (inserted_count, total_cents, batch_id),
            )
        conn.commit()

    return {
        "batch_id": batch_id,
        "batch_key": batch_key,
        "transfer_count": inserted_count,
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

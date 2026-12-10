"""Crash-safe Redis Stream consumer with ordered locking, idempotent settlement, and PEL reclaim."""
from __future__ import annotations

import psycopg
import redis
from .db import connect
from .locks import CONSUMER_GROUP, STREAM_KEY, ensure_consumer_group, get_redis


def settle_transfer(transfer_id: str) -> bool:
    """Apply double-entry ledger postings exactly once inside a single PostgreSQL transaction."""
    for attempt in range(5):
        try:
            with connect() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT transfer_id, from_account, to_account, amount_cents, status
                        FROM transfers
                        WHERE transfer_id = %s
                        FOR UPDATE
                        """,
                        (transfer_id,),
                    )
                    row = cur.fetchone()
                    if row is None or row["status"] == "SETTLED":
                        conn.commit()
                        return False

                    from_acct = row["from_account"]
                    to_acct = row["to_account"]
                    amount = int(row["amount_cents"])

                    ordered = sorted((from_acct, to_acct))
                    cur.execute(
                        """
                        SELECT account_id, balance_cents
                        FROM accounts
                        WHERE account_id = ANY(%s)
                        ORDER BY account_id ASC
                        FOR UPDATE
                        """,
                        (ordered,),
                    )
                    balances = {r["account_id"]: int(r["balance_cents"]) for r in cur.fetchall()}
                    if from_acct not in balances or to_acct not in balances:
                        conn.rollback()
                        return False
                    if balances[from_acct] < amount:
                        conn.rollback()
                        return False

                    cur.execute(
                        """
                        INSERT INTO ledger_entries (transfer_id, account_id, side, amount_cents)
                        VALUES (%s, %s, 'DEBIT', %s), (%s, %s, 'CREDIT', %s)
                        ON CONFLICT (transfer_id, side) DO NOTHING
                        RETURNING entry_id
                        """,
                        (transfer_id, from_acct, amount, transfer_id, to_acct, amount),
                    )
                    inserted = cur.fetchall()
                    if len(inserted) == 2:
                        cur.execute(
                            "UPDATE accounts SET balance_cents = balance_cents - %s, updated_at = NOW() WHERE account_id = %s",
                            (amount, from_acct),
                        )
                        cur.execute(
                            "UPDATE accounts SET balance_cents = balance_cents + %s, updated_at = NOW() WHERE account_id = %s",
                            (amount, to_acct),
                        )
                    cur.execute(
                        "UPDATE transfers SET status = 'SETTLED', settled_at = COALESCE(settled_at, NOW()) WHERE transfer_id = %s",
                        (transfer_id,),
                    )
                conn.commit()
                return len(inserted) == 2
        except psycopg.errors.DeadlockDetected:
            if attempt == 4:
                raise
            continue
    return False


def _process_entry(rclient: redis.Redis, msg_id: str, fields: dict) -> bool:
    transfer_id = fields.get("transfer_id", "")
    did_settle = False
    if transfer_id:
        did_settle = settle_transfer(transfer_id)
    # Acknowledge ONLY AFTER PostgreSQL transaction has committed
    rclient.xack(STREAM_KEY, CONSUMER_GROUP, msg_id)
    return did_settle


def run_worker(
    consumer: str,
    *,
    max_messages: int = 20,
    reclaim_idle_ms: int = 5000,
    block_ms: int = 200,
) -> dict:
    rclient = get_redis()
    ensure_consumer_group(rclient)
    processed = 0
    settled = 0
    reclaimed = 0

    # 1. Reclaim any orphaned pending messages left by crashed consumers
    next_id = "0-0"
    while processed < max_messages:
        res = rclient.xautoclaim(
            STREAM_KEY,
            CONSUMER_GROUP,
            consumer,
            min_idle_time=reclaim_idle_ms,
            start_id=next_id,
            count=min(10, max_messages - processed),
        )
        if not res or len(res) < 2:
            break
        next_id, entries = res[0], res[1]
        if not entries:
            break
        for msg_id, fields in entries:
            if _process_entry(rclient, msg_id, fields):
                settled += 1
            reclaimed += 1
            processed += 1
            if processed >= max_messages:
                break
        if next_id == "0-0":
            break

    # 2. Drain own unacked pending entries (if this consumer restarted with same name)
    if processed < max_messages:
        pending_resp = rclient.xreadgroup(
            CONSUMER_GROUP,
            consumer,
            {STREAM_KEY: "0"},
            count=max_messages - processed,
        )
        for _stream, entries in pending_resp or []:
            for msg_id, fields in entries:
                if _process_entry(rclient, msg_id, fields):
                    settled += 1
                processed += 1
                if processed >= max_messages:
                    break

    # 3. Consume new stream entries
    while processed < max_messages:
        resp = rclient.xreadgroup(
            CONSUMER_GROUP,
            consumer,
            {STREAM_KEY: ">"},
            count=1,
            block=block_ms,
        )
        if not resp:
            break
        for _stream, entries in resp:
            for msg_id, fields in entries:
                if _process_entry(rclient, msg_id, fields):
                    settled += 1
                processed += 1
                if processed >= max_messages:
                    break

    return {
        "consumer": consumer,
        "processed": processed,
        "settled": settled,
        "reclaimed": reclaimed,
    }

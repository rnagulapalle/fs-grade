"""Redis Stream consumer that settles submitted transfers into the ledger."""
from __future__ import annotations

from .db import connect
from .locks import CONSUMER_GROUP, STREAM_KEY, RedisLock, ensure_consumer_group, get_redis


def settle_transfer(transfer_id: str) -> bool:
    """Apply double-entry ledger postings and mark transfer settled."""
    rclient = get_redis()
    lock = RedisLock(rclient, f"transfer:{transfer_id}", ttl_sec=5)
    lock.acquire(timeout_sec=1.0)
    try:
        with connect(autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT transfer_id, from_account, to_account, amount_cents, status
                    FROM transfers
                    WHERE transfer_id = %s
                    """,
                    (transfer_id,),
                )
                row = cur.fetchone()
                if row is None:
                    return False

                amount = int(row["amount_cents"])
                cur.execute(
                    "UPDATE accounts SET balance_cents = balance_cents - %s, updated_at = NOW() WHERE account_id = %s",
                    (amount, row["from_account"]),
                )
                cur.execute(
                    "UPDATE accounts SET balance_cents = balance_cents + %s, updated_at = NOW() WHERE account_id = %s",
                    (amount, row["to_account"]),
                )
                cur.execute(
                    """
                    INSERT INTO ledger_entries (transfer_id, account_id, side, amount_cents)
                    VALUES (%s, %s, 'DEBIT', %s), (%s, %s, 'CREDIT', %s)
                    """,
                    (transfer_id, row["from_account"], amount, transfer_id, row["to_account"], amount),
                )
                cur.execute(
                    "UPDATE transfers SET status = 'SETTLED', settled_at = NOW() WHERE transfer_id = %s",
                    (transfer_id,),
                )
        return True
    finally:
        lock.release()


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
                rclient.xack(STREAM_KEY, CONSUMER_GROUP, msg_id)
                transfer_id = fields.get("transfer_id", "")
                if transfer_id and settle_transfer(transfer_id):
                    settled += 1
                processed += 1
                if processed >= max_messages:
                    break

    return {
        "consumer": consumer,
        "processed": processed,
        "settled": settled,
    }

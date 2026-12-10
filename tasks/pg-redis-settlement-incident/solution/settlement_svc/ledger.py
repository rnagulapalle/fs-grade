"""Transfer submission with ordered locking, available-balance reservation, and transactional outbox."""
from __future__ import annotations

import uuid
import psycopg
import redis
from .db import connect
from .outbox import record_outbox_row, relay_outbox_event


class TransferRejected(Exception):
    """Raised when a transfer violates account or balance rules."""


def submit_transfer(
    client_ref: str,
    from_account: str,
    to_account: str,
    amount_cents: int,
) -> dict:
    if amount_cents <= 0:
        raise TransferRejected("amount_cents must be positive")
    if from_account == to_account:
        raise TransferRejected("from_account and to_account must differ")

    ordered_accounts = sorted((from_account, to_account))

    for attempt in range(5):
        try:
            with connect() as conn:
                with conn.cursor() as cur:
                    # Serialize concurrent submissions touching the same client_ref
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"client_ref:{client_ref}",))
                    cur.execute(
                        "SELECT transfer_id, client_ref, status FROM transfers WHERE client_ref = %s",
                        (client_ref,),
                    )
                    existing = cur.fetchone()
                    if existing is not None:
                        conn.commit()
                        try:
                            relay_outbox_event(existing["transfer_id"])
                        except redis.RedisError:
                            pass
                        return dict(existing)

                    # Lock both accounts in canonical sorted order to prevent deadlocks
                    cur.execute(
                        """
                        SELECT account_id, balance_cents
                        FROM accounts
                        WHERE account_id = ANY(%s)
                        ORDER BY account_id ASC
                        FOR UPDATE
                        """,
                        (ordered_accounts,),
                    )
                    locked = {r["account_id"]: int(r["balance_cents"]) for r in cur.fetchall()}
                    if from_account not in locked or to_account not in locked:
                        conn.rollback()
                        raise TransferRejected("unknown account")

                    cur.execute(
                        """
                        SELECT COALESCE(SUM(amount_cents), 0) AS reserved
                        FROM transfers
                        WHERE from_account = %s AND status = 'PENDING'
                        """,
                        (from_account,),
                    )
                    reserved = int(cur.fetchone()["reserved"])
                    available = locked[from_account] - reserved
                    if available < amount_cents:
                        conn.rollback()
                        raise TransferRejected("insufficient funds")

                    transfer_id = f"tr_{uuid.uuid4().hex[:16]}"
                    cur.execute(
                        """
                        INSERT INTO transfers (transfer_id, client_ref, from_account, to_account, amount_cents, status)
                        VALUES (%s, %s, %s, %s, %s, 'PENDING')
                        ON CONFLICT (client_ref) DO NOTHING
                        RETURNING transfer_id, client_ref, status
                        """,
                        (transfer_id, client_ref, from_account, to_account, amount_cents),
                    )
                    inserted = cur.fetchone()
                    if inserted is None:
                        cur.execute(
                            "SELECT transfer_id, client_ref, status FROM transfers WHERE client_ref = %s",
                            (client_ref,),
                        )
                        existing = cur.fetchone()
                        conn.commit()
                        return dict(existing)

                    record_outbox_row(
                        cur,
                        transfer_id,
                        {"transfer_id": transfer_id, "amount_cents": amount_cents},
                        published=False,
                    )
                conn.commit()
            break
        except psycopg.errors.DeadlockDetected:
            if attempt == 4:
                raise
            continue

    # Relay to Redis ONLY AFTER Postgres COMMIT; failures are recovered by reconcile()
    try:
        relay_outbox_event(transfer_id)
    except redis.RedisError:
        pass

    return {
        "transfer_id": transfer_id,
        "client_ref": client_ref,
        "status": "PENDING",
    }

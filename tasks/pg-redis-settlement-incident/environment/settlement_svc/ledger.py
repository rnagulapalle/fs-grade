"""Transfer submission and account balance validation."""
from __future__ import annotations

import uuid
from .db import connect
from .locks import get_redis
from .outbox import publish_transfer_event, record_outbox_row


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

    rclient = get_redis()
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT transfer_id, client_ref, status FROM transfers WHERE client_ref = %s",
                (client_ref,),
            )
            existing = cur.fetchone()
            if existing is not None:
                return dict(existing)

            cur.execute(
                "SELECT account_id, balance_cents FROM accounts WHERE account_id = %s",
                (from_account,),
            )
            src = cur.fetchone()
            cur.execute(
                "SELECT account_id, balance_cents FROM accounts WHERE account_id = %s",
                (to_account,),
            )
            dst = cur.fetchone()
            if src is None or dst is None:
                raise TransferRejected("unknown account")

            transfer_id = f"tr_{uuid.uuid4().hex[:16]}"
            publish_transfer_event(rclient, transfer_id, amount_cents)

            if src["balance_cents"] < amount_cents:
                conn.rollback()
                raise TransferRejected("insufficient funds")

            cur.execute(
                """
                INSERT INTO transfers (transfer_id, client_ref, from_account, to_account, amount_cents, status)
                VALUES (%s, %s, %s, %s, %s, 'PENDING')
                """,
                (transfer_id, client_ref, from_account, to_account, amount_cents),
            )
            record_outbox_row(
                cur,
                transfer_id,
                {"transfer_id": transfer_id, "amount_cents": amount_cents},
                published=True,
            )
        conn.commit()

    return {
        "transfer_id": transfer_id,
        "client_ref": client_ref,
        "status": "PENDING",
    }

"""Transactional order state persistence and durable outbox enqueueing."""
from __future__ import annotations

from typing import Any

from .db import get_connection
from .leases import get_redis_client
from .models import (
    ALLOWED_TRANSITIONS,
    InvalidEventError,
    OrderEvent,
    TERMINAL_STATUSES,
    VALID_STATUSES,
)

QUEUE_KEY = "dispatch:queue"


def notify_queue(event_id: str) -> None:
    """Best-effort Redis wake-up signal after PostgreSQL commit."""
    try:
        rclient = get_redis_client()
        rclient.rpush(QUEUE_KEY, event_id)
    except Exception:
        pass


def record_event(
    *,
    event_id: str,
    entity_id: str,
    status: str,
    version: int,
    amount_cents: int,
) -> dict[str, Any]:
    event = OrderEvent(
        event_id=str(event_id),
        entity_id=str(entity_id),
        status=str(status),
        version=int(version),
        amount_cents=int(amount_cents),
    )

    if not event.event_id or not event.entity_id:
        raise InvalidEventError("event_id and entity_id must be non-empty")
    if event.status not in VALID_STATUSES:
        raise InvalidEventError(f"unsupported status: {event.status!r}")
    if event.amount_cents <= 0:
        raise InvalidEventError(f"amount_cents must be positive, got {event.amount_cents}")
    if event.version < 1:
        raise InvalidEventError(f"version must be >= 1, got {event.version}")

    is_duplicate = False
    with get_connection(autocommit=False) as conn:
        with conn.cursor() as cur:
            # Serialize concurrent mutations for the same entity (including initial insert).
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (event.entity_id,))

            # Exact duplicate event_id is idempotent.
            cur.execute(
                """
                SELECT event_id, entity_id, status, version, amount_cents
                  FROM outbox_events
                 WHERE event_id = %s
                """,
                (event.event_id,),
            )
            existing_evt = cur.fetchone()
            if existing_evt is not None:
                if (
                    existing_evt["entity_id"] != event.entity_id
                    or existing_evt["status"] != event.status
                    or int(existing_evt["version"]) != event.version
                    or int(existing_evt["amount_cents"]) != event.amount_cents
                ):
                    raise InvalidEventError(
                        f"conflicting payload for existing event_id {event.event_id!r}"
                    )
                is_duplicate = True
            else:
                cur.execute(
                    """
                    SELECT entity_id, status, version, amount_cents
                      FROM orders
                     WHERE entity_id = %s
                       FOR UPDATE
                    """,
                    (event.entity_id,),
                )
                current = cur.fetchone()
                if current is None:
                    if event.status not in ALLOWED_TRANSITIONS[None]:
                        raise InvalidEventError(
                            f"cannot create entity {event.entity_id!r} in status {event.status!r}"
                        )
                    cur.execute(
                        """
                        INSERT INTO orders (entity_id, status, version, amount_cents)
                        VALUES (%s, %s, %s, %s)
                        """,
                        (event.entity_id, event.status, event.version, event.amount_cents),
                    )
                else:
                    cur_status = str(current["status"])
                    cur_version = int(current["version"])
                    if event.version <= cur_version:
                        raise InvalidEventError(
                            f"stale event version {event.version} <= current {cur_version} for {event.entity_id!r}"
                        )
                    if cur_status in TERMINAL_STATUSES:
                        raise InvalidEventError(
                            f"entity {event.entity_id!r} is in terminal status {cur_status!r}"
                        )
                    if event.status not in ALLOWED_TRANSITIONS.get(cur_status, frozenset()):
                        raise InvalidEventError(
                            f"invalid transition {cur_status!r} -> {event.status!r} for {event.entity_id!r}"
                        )
                    cur.execute(
                        """
                        UPDATE orders
                           SET status = %s,
                               version = %s,
                               amount_cents = %s,
                               updated_at = NOW()
                         WHERE entity_id = %s
                        """,
                        (event.status, event.version, event.amount_cents, event.entity_id),
                    )

                cur.execute(
                    """
                    INSERT INTO outbox_events (
                        event_id, entity_id, status, version, amount_cents,
                        dispatch_status, idempotency_key
                    )
                    VALUES (%s, %s, %s, %s, %s, 'pending', %s)
                    """,
                    (
                        event.event_id,
                        event.entity_id,
                        event.status,
                        event.version,
                        event.amount_cents,
                        event.effective_idempotency_key,
                    ),
                )
        conn.commit()

    if not is_duplicate:
        notify_queue(event.event_id)

    return {
        "event_id": event.event_id,
        "entity_id": event.entity_id,
        "status": event.status,
        "version": event.version,
        "amount_cents": event.amount_cents,
        "accepted": True,
    }

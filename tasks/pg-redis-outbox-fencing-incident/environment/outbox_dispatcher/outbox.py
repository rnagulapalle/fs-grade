"""Order recording and dispatch queue publishing."""
from __future__ import annotations

import json
from typing import Any

from .db import get_connection
from .leases import get_redis_client
from .models import InvalidEventError, OrderEvent, VALID_STATUSES

QUEUE_KEY = "dispatch:queue"


def record_event(
    *,
    event_id: str,
    entity_id: str,
    status: str,
    version: int,
    amount_cents: int,
) -> dict[str, Any]:
    event = OrderEvent(
        event_id=event_id,
        entity_id=entity_id,
        status=status,
        version=int(version),
        amount_cents=int(amount_cents),
    )

    try:
        rclient = get_redis_client()
        rclient.rpush(QUEUE_KEY, json.dumps(event.to_payload()))
    except Exception:
        pass

    if event.status not in VALID_STATUSES:
        raise InvalidEventError(f"unsupported status: {event.status!r}")
    if event.amount_cents <= 0:
        raise InvalidEventError(f"amount_cents must be positive, got {event.amount_cents}")
    if event.version < 1:
        raise InvalidEventError(f"version must be >= 1, got {event.version}")

    with get_connection(autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO orders (entity_id, status, version, amount_cents)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (entity_id) DO UPDATE
                   SET status = EXCLUDED.status,
                       version = EXCLUDED.version,
                       amount_cents = EXCLUDED.amount_cents,
                       updated_at = NOW()
                """,
                (event.entity_id, event.status, event.version, event.amount_cents),
            )
            cur.execute(
                """
                INSERT INTO outbox_events (event_id, entity_id, status, version, amount_cents, dispatch_status)
                VALUES (%s, %s, %s, %s, %s, 'pending')
                ON CONFLICT (event_id) DO NOTHING
                """,
                (event.event_id, event.entity_id, event.status, event.version, event.amount_cents),
            )
        conn.commit()

    return {
        "event_id": event.event_id,
        "entity_id": event.entity_id,
        "status": event.status,
        "version": event.version,
        "amount_cents": event.amount_cents,
        "accepted": True,
    }

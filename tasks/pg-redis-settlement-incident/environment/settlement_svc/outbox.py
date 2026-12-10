"""Outbox event relay from PostgreSQL to Redis Streams."""
from __future__ import annotations

import json
import redis
from .locks import STREAM_KEY, ensure_consumer_group


def publish_transfer_event(client: redis.Redis, transfer_id: str, amount_cents: int) -> str:
    ensure_consumer_group(client)
    return client.xadd(
        STREAM_KEY,
        {
            "transfer_id": transfer_id,
            "amount_cents": str(amount_cents),
        },
    )


def record_outbox_row(cur, transfer_id: str, payload: dict, *, published: bool = False) -> None:
    cur.execute(
        """
        INSERT INTO outbox_events (transfer_id, payload, published, published_at)
        VALUES (%s, %s::jsonb, %s, CASE WHEN %s THEN NOW() ELSE NULL END)
        """,
        (transfer_id, json.dumps(payload), published, published),
    )

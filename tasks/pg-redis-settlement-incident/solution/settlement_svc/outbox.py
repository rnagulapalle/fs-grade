"""Transactional outbox relay from PostgreSQL to Redis Streams."""
from __future__ import annotations

import json
import redis
from .db import connect
from .locks import STREAM_KEY, ensure_consumer_group, get_redis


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
        ON CONFLICT (transfer_id) DO NOTHING
        """,
        (transfer_id, json.dumps(payload), published, published),
    )


def relay_outbox_event(transfer_id: str, rclient: redis.Redis | None = None) -> bool:
    """Relay a single committed outbox row to Redis after DB commit."""
    client = rclient or get_redis()
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT event_id, transfer_id, payload
                FROM outbox_events
                WHERE transfer_id = %s AND NOT published
                FOR UPDATE SKIP LOCKED
                """,
                (transfer_id,),
            )
            row = cur.fetchone()
            if row is None:
                return False
            payload = row["payload"]
            amount_cents = int(payload["amount_cents"])
            publish_transfer_event(client, row["transfer_id"], amount_cents)
            cur.execute(
                "UPDATE outbox_events SET published = TRUE, published_at = NOW() WHERE event_id = %s",
                (row["event_id"],),
            )
        conn.commit()
    return True


def publish_pending_outbox(rclient: redis.Redis | None = None, *, limit: int = 200) -> int:
    """Relay all committed unpublished outbox rows to Redis Streams."""
    client = rclient or get_redis()
    published_count = 0
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT event_id, transfer_id, payload
                FROM outbox_events
                WHERE NOT published
                ORDER BY event_id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (limit,),
            )
            rows = cur.fetchall()
            for row in rows:
                payload = row["payload"]
                publish_transfer_event(client, row["transfer_id"], int(payload["amount_cents"]))
                cur.execute(
                    "UPDATE outbox_events SET published = TRUE, published_at = NOW() WHERE event_id = %s",
                    (row["event_id"],),
                )
                published_count += 1
        conn.commit()
    return published_count

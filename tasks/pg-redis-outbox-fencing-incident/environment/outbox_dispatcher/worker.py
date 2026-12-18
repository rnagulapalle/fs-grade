"""Queue worker that dispatches order events to the downstream webhook sink."""
from __future__ import annotations

import json
from typing import Any

from .db import get_connection
from .leases import acquire_lease, get_redis_client, release_lease
from .models import OrderEvent, SinkDeliveryError, StaleLeaseError
from .outbox import QUEUE_KEY
from .sink_client import post_event


def run_worker(
    worker_id: str,
    *,
    max_events: int = 20,
    lease_ttl_ms: int = 5000,
    poll_ms: int = 200,
) -> dict[str, Any]:
    rclient = get_redis_client()
    delivered = 0
    skipped_stale = 0
    errors = 0
    timeout_sec = max(poll_ms / 1000.0, 0.05)

    for _ in range(max_events):
        item = rclient.blpop(QUEUE_KEY, timeout=timeout_sec)
        if item is None:
            break
        _, raw_payload = item
        data = json.loads(raw_payload)
        event = OrderEvent(
            event_id=str(data["event_id"]),
            entity_id=str(data["entity_id"]),
            status=str(data["status"]),
            version=int(data["version"]),
            amount_cents=int(data["amount_cents"]),
        )

        lease = acquire_lease(event.entity_id, worker_id, ttl_ms=lease_ttl_ms)
        if lease is None:
            skipped_stale += 1
            continue

        try:
            with get_connection(autocommit=False) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE outbox_events
                           SET dispatch_status = 'dispatching',
                               worker_id = %s
                         WHERE event_id = %s
                        """,
                        (worker_id, event.event_id),
                    )
                conn.commit()

            post_event(event)

            with get_connection(autocommit=False) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE outbox_events
                           SET dispatch_status = 'delivered',
                               delivered_at = NOW()
                         WHERE event_id = %s
                        """,
                        (event.event_id,),
                    )
                    cur.execute(
                        """
                        UPDATE orders
                           SET delivered_status = %s,
                               delivered_version = %s,
                               updated_at = NOW()
                         WHERE entity_id = %s
                        """,
                        (event.status, event.version, event.entity_id),
                    )
                conn.commit()
            delivered += 1
        except StaleLeaseError:
            skipped_stale += 1
        except SinkDeliveryError:
            errors += 1
        finally:
            release_lease(lease)

    return {
        "worker_id": worker_id,
        "delivered": delivered,
        "skipped_stale": skipped_stale,
        "errors": errors,
    }

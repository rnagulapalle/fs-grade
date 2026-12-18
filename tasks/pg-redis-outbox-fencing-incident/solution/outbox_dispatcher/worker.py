"""Outbox worker enforcing per-entity ordering, monotonic writer epochs, and safe retries."""
from __future__ import annotations

import time
from typing import Any

from .db import get_connection
from .leases import acquire_lease, get_redis_client, release_lease
from .models import Lease, OrderEvent, SinkDeliveryError, StaleLeaseError
from .outbox import QUEUE_KEY
from .sink_client import post_event


def _drain_queue_hint() -> None:
    try:
        rclient = get_redis_client()
        rclient.lpop(QUEUE_KEY)
    except Exception:
        pass


def _claim_next_event(
    worker_id: str,
    *,
    lease_ttl_ms: int,
) -> tuple[OrderEvent, Lease] | None:
    with get_connection(autocommit=True) as probe_conn:
        with probe_conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT entity_id
                  FROM outbox_events
                 WHERE dispatch_status <> 'delivered'
                 ORDER BY entity_id
                """
            )
            candidates = [str(r["entity_id"]) for r in cur.fetchall()]

    for entity_id in candidates:
        with get_connection(autocommit=False) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT entity_id, last_writer_epoch
                      FROM orders
                     WHERE entity_id = %s
                       FOR UPDATE SKIP LOCKED
                    """,
                    (entity_id,),
                )
                order_row = cur.fetchone()
                if order_row is None:
                    conn.rollback()
                    continue

                cur.execute(
                    """
                    SELECT event_id, entity_id, status, version, amount_cents,
                           dispatch_status, idempotency_key,
                           (lease_expires_at IS NULL OR lease_expires_at <= NOW()) AS lease_expired
                      FROM outbox_events
                     WHERE entity_id = %s
                       AND dispatch_status <> 'delivered'
                     ORDER BY version ASC, event_id ASC
                     LIMIT 1
                       FOR UPDATE
                    """,
                    (entity_id,),
                )
                evt_row = cur.fetchone()
                if evt_row is None:
                    conn.rollback()
                    continue

                is_pending = evt_row["dispatch_status"] == "pending"
                is_expired_inflight = (
                    evt_row["dispatch_status"] == "dispatching"
                    and bool(evt_row["lease_expired"])
                )
                if not (is_pending or is_expired_inflight):
                    conn.rollback()
                    continue

                cur.execute("SELECT nextval('dispatch_epoch_seq') AS epoch")
                next_epoch = int(cur.fetchone()["epoch"])
                cur_epoch = int(order_row["last_writer_epoch"])
                if next_epoch <= cur_epoch:
                    next_epoch = cur_epoch + 1

                lease = acquire_lease(
                    entity_id,
                    worker_id,
                    epoch=next_epoch,
                    ttl_ms=lease_ttl_ms,
                    allow_takeover=is_expired_inflight,
                )
                if lease is None:
                    conn.rollback()
                    continue

                cur.execute(
                    """
                    UPDATE orders
                       SET last_writer_epoch = %s,
                           updated_at = NOW()
                     WHERE entity_id = %s
                       AND last_writer_epoch < %s
                    """,
                    (lease.epoch, entity_id, lease.epoch),
                )
                if cur.rowcount != 1:
                    conn.rollback()
                    release_lease(lease)
                    continue

                cur.execute(
                    """
                    UPDATE outbox_events
                       SET dispatch_status = 'dispatching',
                           worker_id = %s,
                           writer_epoch = %s,
                           lease_expires_at = NOW() + (%s * INTERVAL '1 millisecond'),
                           attempts = attempts + 1
                     WHERE event_id = %s
                    """,
                    (worker_id, lease.epoch, max(int(lease_ttl_ms), 100), evt_row["event_id"]),
                )
                conn.commit()

                event = OrderEvent(
                    event_id=str(evt_row["event_id"]),
                    entity_id=str(evt_row["entity_id"]),
                    status=str(evt_row["status"]),
                    version=int(evt_row["version"]),
                    amount_cents=int(evt_row["amount_cents"]),
                    idempotency_key=evt_row["idempotency_key"],
                )
                return event, lease

    return None


def _commit_delivery(event: OrderEvent, lease: Lease) -> None:
    with get_connection(autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE orders
                   SET delivered_status = CASE
                           WHEN delivered_version < %s THEN %s
                           ELSE delivered_status
                       END,
                       delivered_version = GREATEST(delivered_version, %s),
                       updated_at = NOW()
                 WHERE entity_id = %s
                   AND last_writer_epoch = %s
                """,
                (event.version, event.status, event.version, event.entity_id, lease.epoch),
            )
            if cur.rowcount != 1:
                conn.rollback()
                raise StaleLeaseError(
                    f"lost writer_epoch {lease.epoch} before committing order {event.entity_id}"
                )

            cur.execute(
                """
                UPDATE outbox_events
                   SET dispatch_status = 'delivered',
                       delivered_at = NOW()
                 WHERE event_id = %s
                   AND writer_epoch = %s
                """,
                (event.event_id, lease.epoch),
            )
            if cur.rowcount != 1:
                conn.rollback()
                raise StaleLeaseError(
                    f"lost writer_epoch {lease.epoch} before marking event {event.event_id} delivered"
                )
        conn.commit()


def _has_undelivered_events() -> bool:
    with get_connection(autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM outbox_events WHERE dispatch_status <> 'delivered' LIMIT 1"
            )
            return cur.fetchone() is not None


def run_worker(
    worker_id: str,
    *,
    max_events: int = 20,
    lease_ttl_ms: int = 5000,
    poll_ms: int = 200,
) -> dict[str, Any]:
    delivered = 0
    skipped_stale = 0
    errors = 0
    poll_window_sec = max(poll_ms / 1000.0, 0.1)

    processed = 0
    while processed < max_events:
        claimed = _claim_next_event(worker_id, lease_ttl_ms=lease_ttl_ms)
        if claimed is None:
            if not _has_undelivered_events():
                break
            # Brief poll window in case peer workers finish an in-flight earlier version.
            deadline = time.monotonic() + poll_window_sec
            while time.monotonic() < deadline and claimed is None:
                time.sleep(0.03)
                claimed = _claim_next_event(worker_id, lease_ttl_ms=lease_ttl_ms)
            if claimed is None:
                break

        event, lease = claimed
        processed += 1
        _drain_queue_hint()
        try:
            post_event(
                event,
                idempotency_key=event.effective_idempotency_key,
                writer_epoch=lease.epoch,
            )
            _commit_delivery(event, lease)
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

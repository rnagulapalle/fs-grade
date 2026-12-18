"""Durable recovery and cross-system sink reconciliation."""
from __future__ import annotations

from collections import Counter
from typing import Any

from .db import get_connection
from .outbox import notify_queue
from .sink_client import list_deliveries, list_entities


def recover(*, lease_ttl_ms: int = 5000) -> dict[str, Any]:
    _ = lease_ttl_ms
    with get_connection(autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE outbox_events
                   SET dispatch_status = 'pending',
                       worker_id = NULL,
                       lease_expires_at = NULL
                 WHERE dispatch_status = 'dispatching'
                   AND (lease_expires_at IS NULL OR lease_expires_at <= NOW())
                RETURNING event_id
                """
            )
            reclaimed_rows = cur.fetchall()
            reclaimed_expired = len(reclaimed_rows)

            cur.execute(
                """
                SELECT event_id
                  FROM outbox_events
                 WHERE dispatch_status = 'pending'
                 ORDER BY entity_id, version, event_id
                """
            )
            pending_rows = cur.fetchall()
        conn.commit()

    for row in pending_rows:
        notify_queue(str(row["event_id"]))

    return {
        "recovered_pending": len(pending_rows),
        "reclaimed_expired": reclaimed_expired,
    }


def verify() -> dict[str, Any]:
    errors: list[str] = []

    with get_connection(autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT entity_id, status, version, amount_cents,
                       delivered_status, delivered_version
                  FROM orders
                 ORDER BY entity_id
                """
            )
            pg_orders = {str(r["entity_id"]): dict(r) for r in cur.fetchall()}

            cur.execute(
                """
                SELECT event_id, entity_id, status, version, amount_cents, dispatch_status
                  FROM outbox_events
                 ORDER BY entity_id, version, event_id
                """
            )
            pg_events = [dict(r) for r in cur.fetchall()]

    undelivered_events = sum(1 for e in pg_events if e["dispatch_status"] != "delivered")
    if undelivered_events > 0:
        errors.append(f"{undelivered_events} outbox event(s) are not marked delivered in PostgreSQL")

    try:
        sink_entities_list = list_entities()
        sink_deliveries = list_deliveries()
    except Exception as exc:
        errors.append(f"failed to query downstream sink: {exc}")
        return {
            "ok": False,
            "undelivered_events": undelivered_events,
            "missing_at_sink": len(pg_events),
            "duplicate_sink_deliveries": 0,
            "status_mismatches": len(pg_orders),
            "errors": errors,
        }

    sink_entities = {str(e["entity_id"]): e for e in sink_entities_list}
    delivery_counts = Counter(str(d["event_id"]) for d in sink_deliveries)
    pg_event_ids = {str(e["event_id"]) for e in pg_events}

    missing_at_sink = 0
    for evt in pg_events:
        eid = str(evt["event_id"])
        if delivery_counts.get(eid, 0) == 0:
            missing_at_sink += 1
            errors.append(f"event {eid} missing from downstream sink deliveries")

    duplicate_sink_deliveries = 0
    for eid, cnt in sorted(delivery_counts.items()):
        if cnt > 1:
            duplicate_sink_deliveries += 1
            errors.append(f"event {eid} delivered {cnt} times at downstream sink")
        if eid not in pg_event_ids:
            errors.append(f"phantom delivery {eid} present at sink without PostgreSQL outbox row")

    status_mismatches = 0
    for entity_id, order in sorted(pg_orders.items()):
        if order["delivered_status"] != order["status"] or int(order["delivered_version"]) != int(order["version"]):
            status_mismatches += 1
            errors.append(
                f"order {entity_id} local delivered state ({order['delivered_status']} v{order['delivered_version']}) "
                f"!= committed state ({order['status']} v{order['version']})"
            )
            continue

        sink_ent = sink_entities.get(entity_id)
        if sink_ent is None:
            status_mismatches += 1
            errors.append(f"entity {entity_id} missing from downstream sink entities")
            continue

        if (
            str(sink_ent.get("status")) != str(order["status"])
            or int(sink_ent.get("version", -1)) != int(order["version"])
            or int(sink_ent.get("amount_cents", -1)) != int(order["amount_cents"])
        ):
            status_mismatches += 1
            errors.append(
                f"entity {entity_id} sink state ({sink_ent.get('status')} v{sink_ent.get('version')} "
                f"amt={sink_ent.get('amount_cents')}) != PostgreSQL state "
                f"({order['status']} v{order['version']} amt={order['amount_cents']})"
            )

    for entity_id in sorted(set(sink_entities) - set(pg_orders)):
        status_mismatches += 1
        errors.append(f"phantom entity {entity_id} present at sink without PostgreSQL order row")

    ok = (
        undelivered_events == 0
        and missing_at_sink == 0
        and duplicate_sink_deliveries == 0
        and status_mismatches == 0
        and len(errors) == 0
    )
    return {
        "ok": ok,
        "undelivered_events": undelivered_events,
        "missing_at_sink": missing_at_sink,
        "duplicate_sink_deliveries": duplicate_sink_deliveries,
        "status_mismatches": status_mismatches,
        "errors": errors,
    }

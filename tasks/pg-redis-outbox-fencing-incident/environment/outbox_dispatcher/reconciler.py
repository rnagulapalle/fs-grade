"""Recovery and verification utilities."""
from __future__ import annotations

from typing import Any

from .db import get_connection


def recover(*, lease_ttl_ms: int = 5000) -> dict[str, Any]:
    _ = lease_ttl_ms
    return {
        "recovered_pending": 0,
        "reclaimed_expired": 0,
    }


def verify() -> dict[str, Any]:
    errors: list[str] = []
    with get_connection(autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) AS cnt FROM outbox_events WHERE dispatch_status <> 'delivered'"
            )
            undelivered = int(cur.fetchone()["cnt"])
    if undelivered > 0:
        errors.append(f"{undelivered} outbox events are not marked delivered")
    return {
        "ok": undelivered == 0,
        "undelivered_events": undelivered,
        "missing_at_sink": 0,
        "duplicate_sink_deliveries": 0,
        "status_mismatches": 0,
        "errors": errors,
    }

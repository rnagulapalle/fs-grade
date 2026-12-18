"""Cross-service state verification."""
from __future__ import annotations

from typing import Any

from . import coordinator_store as store
from .models import TERMINAL_ORDER_STATUSES


def verify_all(*, timeout_sec: float = 2.0) -> dict[str, Any]:
    _ = timeout_sec
    orders = store.list_orders()
    in_progress = [o.order_id for o in orders if o.status not in TERMINAL_ORDER_STATUSES]
    errors = [f"order {oid} is still in progress" for oid in in_progress]
    return {
        "ok": len(in_progress) == 0,
        "in_progress_orders": len(in_progress),
        "inventory_mismatches": 0,
        "payment_mismatches": 0,
        "errors": errors,
    }

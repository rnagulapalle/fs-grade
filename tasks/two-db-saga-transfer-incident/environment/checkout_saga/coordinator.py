"""Checkout coordinator orchestrating inventory and payments services over HTTP."""
from __future__ import annotations

from typing import Any

from .clients import (
    InventoryClient,
    ParticipantError,
    ParticipantRejectedError,
    PaymentsClient,
)
from . import coordinator_store as store
from .models import OrderItem, TERMINAL_ORDER_STATUSES, parse_items


def submit_order(
    order_id: str,
    customer_id: str,
    amount_cents: int,
    raw_items: Any,
    *,
    timeout_sec: float = 2.0,
) -> dict[str, Any]:
    order_id = str(order_id).strip()
    customer_id = str(customer_id).strip()
    if not order_id or not customer_id:
        raise ValueError("order_id and customer_id must be non-empty")
    if isinstance(amount_cents, bool) or not isinstance(amount_cents, int) or amount_cents <= 0:
        raise ValueError("amount_cents must be a positive integer")
    items: list[OrderItem] = parse_items(raw_items)

    existing = store.get_order(order_id)
    if existing is not None and existing.status in TERMINAL_ORDER_STATUSES:
        return existing.to_dict()

    inv = InventoryClient(timeout=timeout_sec)
    pay = PaymentsClient(timeout=timeout_sec)

    try:
        inv.reserve(order_id, items)
    except ParticipantError as exc:
        try:
            inv.release(order_id)
        except ParticipantError:
            pass
        rec = store.save_order(order_id, customer_id, amount_cents, items, "aborted", str(exc))
        return rec.to_dict()

    store.save_order(order_id, customer_id, amount_cents, items, "reserved", None)

    try:
        pay.charge(order_id, customer_id, amount_cents)
    except ParticipantRejectedError as exc:
        try:
            inv.release(order_id)
        except ParticipantError:
            pass
        rec = store.save_order(order_id, customer_id, amount_cents, items, "aborted", str(exc))
        return rec.to_dict()
    except ParticipantError as exc:
        try:
            inv.release(order_id)
        except ParticipantError:
            pass
        rec = store.save_order(order_id, customer_id, amount_cents, items, "aborted", str(exc))
        return rec.to_dict()

    store.update_status(order_id, "charged", None)

    try:
        inv.commit(order_id)
    except ParticipantError as exc:
        store.update_status(order_id, "aborting", str(exc))
        try:
            pay.refund(order_id)
        except ParticipantError:
            pass
        try:
            inv.release(order_id)
        except ParticipantError:
            pass
        store.update_status(order_id, "aborted", str(exc))
        rec = store.get_order(order_id)
        assert rec is not None
        return rec.to_dict()

    store.update_status(order_id, "confirmed", None)
    rec = store.get_order(order_id)
    assert rec is not None
    return rec.to_dict()


def recover_orders(*, timeout_sec: float = 2.0) -> dict[str, Any]:
    inv = InventoryClient(timeout=timeout_sec)
    orders = store.list_orders_by_status(("aborting",))
    recovered = 0
    confirmed = 0
    aborted = 0
    errors = 0

    for order in orders:
        try:
            inv.release(order.order_id)
            store.update_status(order.order_id, "aborted", order.reason or "recovered")
            recovered += 1
            aborted += 1
        except ParticipantError:
            errors += 1

    return {
        "recovered": recovered,
        "confirmed": confirmed,
        "aborted": aborted,
        "errors": errors,
    }

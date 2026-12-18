"""Checkout coordinator orchestrating inventory and payments services over HTTP."""
from __future__ import annotations

import os
from typing import Any
import uuid

from .clients import (
    InventoryClient,
    ParticipantError,
    ParticipantRejectedError,
    ParticipantTimeoutError,
    ParticipantTransportError,
    PaymentsClient,
)
from . import coordinator_store as store
from .models import OrderItem, OrderRecord, TERMINAL_ORDER_STATUSES, parse_items


def _compensate_and_abort(
    order_id: str,
    reason: str,
    inv: InventoryClient,
    pay: PaymentsClient,
) -> OrderRecord:
    store.update_status(order_id, "aborting", reason)
    pay_ok = False
    inv_ok = False
    try:
        pay.refund(order_id)
        pay_ok = True
    except ParticipantError:
        pass
    try:
        inv.release(order_id)
        inv_ok = True
    except ParticipantError:
        pass

    if pay_ok and inv_ok:
        rec = store.update_status(order_id, "aborted", reason)
        assert rec is not None
        return rec

    rec = store.get_order(order_id)
    assert rec is not None
    return rec


def _reconcile_one(
    order: OrderRecord,
    inv: InventoryClient,
    pay: PaymentsClient,
) -> OrderRecord:
    oid = order.order_id
    inv_rec = inv.get_reservation(oid)
    pay_rec = pay.get_payment(oid)
    inv_st = str(inv_rec["status"]) if inv_rec is not None else None
    pay_st = str(pay_rec["status"]) if pay_rec is not None else None

    if inv_st == "committed" and pay_st == "charged":
        rec = store.update_status(oid, "confirmed", None)
        assert rec is not None
        return rec

    if order.status == "aborting" or inv_st == "released" or pay_st == "refunded":
        return _compensate_and_abort(oid, order.reason or "recovered_abort", inv, pay)

    if pay_st == "charged" and inv_st == "reserved":
        store.update_status(oid, "charged", None)
        try:
            inv.commit(oid)
            rec = store.update_status(oid, "confirmed", None)
            assert rec is not None
            return rec
        except ParticipantRejectedError as exc:
            return _compensate_and_abort(oid, str(exc), inv, pay)

    return _compensate_and_abort(oid, order.reason or "recovered_incomplete", inv, pay)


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

    # Persist pending intent BEFORE issuing any remote participant call.
    existing, created = store.create_or_get_pending(order_id, customer_id, amount_cents, items)
    if existing.status in TERMINAL_ORDER_STATUSES:
        return existing.to_dict()

    inv = InventoryClient(timeout=timeout_sec)
    pay = PaymentsClient(timeout=timeout_sec)

    if not created:
        rec = _reconcile_one(existing, inv, pay)
        return rec.to_dict()

    # Step 1: Reserve inventory (idempotent retry on immediate connection drop; abort on timeout).
    try:
        inv.reserve(order_id, items)
    except ParticipantTimeoutError as exc:
        rec = _compensate_and_abort(order_id, str(exc), inv, pay)
        return rec.to_dict()
    except ParticipantTransportError as exc:
        try:
            inv.reserve(order_id, items)
        except ParticipantError as exc2:
            rec = _compensate_and_abort(order_id, str(exc2), inv, pay)
            return rec.to_dict()
    except ParticipantRejectedError as exc:
        rec = _compensate_and_abort(order_id, str(exc), inv, pay)
        return rec.to_dict()

    store.update_status(order_id, "reserved", None)

    # Step 2: Charge wallet (idempotent retry on immediate connection drop; abort on timeout/reject).
    try:
        pay.charge(order_id, customer_id, amount_cents)
    except ParticipantTimeoutError as exc:
        rec = _compensate_and_abort(order_id, str(exc), inv, pay)
        return rec.to_dict()
    except ParticipantTransportError as exc:
        try:
            pay.charge(order_id, customer_id, amount_cents)
        except ParticipantError as exc2:
            rec = _compensate_and_abort(order_id, str(exc2), inv, pay)
            return rec.to_dict()
    except ParticipantRejectedError as exc:
        rec = _compensate_and_abort(order_id, str(exc), inv, pay)
        return rec.to_dict()

    store.update_status(order_id, "charged", None)

    # Step 3: Commit inventory reservation (idempotent retry on transport drop; compensate on 409).
    try:
        inv.commit(order_id)
    except ParticipantTransportError:
        try:
            inv.commit(order_id)
        except ParticipantRejectedError as exc2:
            rec = _compensate_and_abort(order_id, str(exc2), inv, pay)
            return rec.to_dict()
        except ParticipantError:
            rec = store.get_order(order_id)
            assert rec is not None
            return rec.to_dict()
    except ParticipantRejectedError as exc:
        rec = _compensate_and_abort(order_id, str(exc), inv, pay)
        return rec.to_dict()

    rec = store.update_status(order_id, "confirmed", None)
    assert rec is not None
    return rec.to_dict()


def recover_orders(*, timeout_sec: float = 2.0) -> dict[str, Any]:
    inv = InventoryClient(timeout=timeout_sec)
    pay = PaymentsClient(timeout=timeout_sec)
    owner = f"rec-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    claimed = store.claim_non_terminal_orders(owner, lease_sec=15.0)

    recovered = 0
    confirmed = 0
    aborted = 0
    errors = 0

    for order in claimed:
        try:
            final_rec = _reconcile_one(order, inv, pay)
            if final_rec.status == "confirmed":
                recovered += 1
                confirmed += 1
            elif final_rec.status == "aborted":
                recovered += 1
                aborted += 1
            else:
                errors += 1
        except ParticipantError:
            errors += 1
        finally:
            store.release_claim(order.order_id, owner)

    return {
        "recovered": recovered,
        "confirmed": confirmed,
        "aborted": aborted,
        "errors": errors,
    }

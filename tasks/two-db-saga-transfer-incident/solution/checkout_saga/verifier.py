"""Authoritative three-way cross-service verification."""
from __future__ import annotations

from typing import Any

from .clients import InventoryClient, PaymentsClient
from . import coordinator_store as store
from .models import TERMINAL_ORDER_STATUSES


def verify_all(*, timeout_sec: float = 2.0) -> dict[str, Any]:
    orders = store.list_orders()
    orders_by_id = {o.order_id: o for o in orders}

    inv = InventoryClient(timeout=timeout_sec)
    pay = PaymentsClient(timeout=timeout_sec)

    skus = inv.list_skus()
    reservations = inv.list_reservations()
    wallets = pay.list_wallets()
    payments = pay.list_payments()

    res_by_id = {str(r["order_id"]): r for r in reservations}
    pay_by_id = {str(p["order_id"]): p for p in payments}

    errors: list[str] = []
    in_progress_orders = 0
    inventory_mismatches = 0
    payment_mismatches = 0

    for order in orders:
        if order.status not in TERMINAL_ORDER_STATUSES:
            in_progress_orders += 1
            errors.append(f"order {order.order_id} is still in progress ({order.status})")

    # Check SKU invariants and aggregate reservation totals.
    expected_reserved: dict[str, int] = {}
    expected_committed: dict[str, int] = {}
    for res in reservations:
        st = str(res["status"])
        for it in res.get("items", []):
            sku = str(it["sku"])
            qty = int(it["qty"])
            if st == "reserved":
                expected_reserved[sku] = expected_reserved.get(sku, 0) + qty
            elif st == "committed":
                expected_committed[sku] = expected_committed.get(sku, 0) + qty

    for sku_row in skus:
        sku = str(sku_row["sku"])
        avail = int(sku_row["available"])
        rsv = int(sku_row["reserved"])
        cmt = int(sku_row["committed"])
        if avail < 0 or rsv < 0 or cmt < 0:
            inventory_mismatches += 1
            errors.append(f"sku {sku} has negative counter: {sku_row}")
        if rsv != expected_reserved.get(sku, 0):
            inventory_mismatches += 1
            errors.append(f"sku {sku} reserved={rsv} != reservation sum={expected_reserved.get(sku, 0)}")
        if cmt != expected_committed.get(sku, 0):
            inventory_mismatches += 1
            errors.append(f"sku {sku} committed={cmt} != committed reservation sum={expected_committed.get(sku, 0)}")
        if in_progress_orders == 0 and rsv != 0:
            inventory_mismatches += 1
            errors.append(f"sku {sku} has lingering reserved={rsv} with no in-progress orders")

    # Check wallet non-negativity.
    for w in wallets:
        if int(w["balance_cents"]) < 0:
            payment_mismatches += 1
            errors.append(f"wallet {w['customer_id']} has negative balance {w['balance_cents']}")

    # Reconcile every coordinator order against BOTH inventory and payments.
    for order in orders:
        oid = order.order_id
        res = res_by_id.get(oid)
        pmt = pay_by_id.get(oid)

        if order.status == "confirmed":
            if res is None or str(res.get("status")) != "committed":
                inventory_mismatches += 1
                errors.append(
                    f"confirmed order {oid} missing committed reservation (found={res.get('status') if res else None})"
                )
            else:
                want_items = {it.sku: it.qty for it in order.items}
                got_items = {str(it["sku"]): int(it["qty"]) for it in res.get("items", [])}
                if want_items != got_items:
                    inventory_mismatches += 1
                    errors.append(f"confirmed order {oid} items mismatch: coord={want_items} inv={got_items}")

            if (
                pmt is None
                or str(pmt.get("status")) != "charged"
                or str(pmt.get("customer_id")) != order.customer_id
                or int(pmt.get("amount_cents", -1)) != order.amount_cents
            ):
                payment_mismatches += 1
                errors.append(f"confirmed order {oid} payment mismatch (found={pmt})")

        elif order.status == "aborted":
            if res is not None and str(res.get("status")) in ("reserved", "committed"):
                inventory_mismatches += 1
                errors.append(f"aborted order {oid} still holds inventory status={res.get('status')}")
            if pmt is not None and str(pmt.get("status")) == "charged":
                payment_mismatches += 1
                errors.append(f"aborted order {oid} still has charged payment")

    # Check for orphan active reservations or orphan charged payments unknown to coordinator.
    for oid, res in res_by_id.items():
        if str(res.get("status")) in ("reserved", "committed"):
            order = orders_by_id.get(oid)
            if order is None:
                inventory_mismatches += 1
                errors.append(f"orphan active reservation for unknown order {oid} ({res.get('status')})")

    for oid, pmt in pay_by_id.items():
        if str(pmt.get("status")) == "charged":
            order = orders_by_id.get(oid)
            if order is None:
                payment_mismatches += 1
                errors.append(f"orphan charged payment for unknown order {oid}")

    ok = in_progress_orders == 0 and inventory_mismatches == 0 and payment_mismatches == 0 and len(errors) == 0
    return {
        "ok": ok,
        "in_progress_orders": in_progress_orders,
        "inventory_mismatches": inventory_mismatches,
        "payment_mismatches": payment_mismatches,
        "errors": errors,
    }

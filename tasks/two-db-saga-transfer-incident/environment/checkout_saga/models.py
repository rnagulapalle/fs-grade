"""Domain models and validation helpers for checkout_saga."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

ORDER_STATUSES = frozenset({"pending", "reserved", "charged", "confirmed", "aborting", "aborted"})
TERMINAL_ORDER_STATUSES = frozenset({"confirmed", "aborted"})


@dataclass(frozen=True)
class OrderItem:
    sku: str
    qty: int

    def to_dict(self) -> dict[str, Any]:
        return {"sku": self.sku, "qty": self.qty}


@dataclass(frozen=True)
class OrderRecord:
    order_id: str
    customer_id: str
    amount_cents: int
    items: tuple[OrderItem, ...]
    status: str
    reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "customer_id": self.customer_id,
            "amount_cents": self.amount_cents,
            "items": [it.to_dict() for it in self.items],
            "status": self.status,
            "reason": self.reason,
        }


def parse_items(raw_items: Any) -> list[OrderItem]:
    if not isinstance(raw_items, list) or not raw_items:
        raise ValueError("items must be a non-empty list")
    parsed: list[OrderItem] = []
    seen: dict[str, int] = {}
    order: list[str] = []
    for entry in raw_items:
        if not isinstance(entry, dict):
            raise ValueError("each item must be an object with sku and qty")
        sku = str(entry.get("sku", "")).strip()
        if not sku:
            raise ValueError("item sku must be non-empty")
        qty = entry.get("qty")
        if isinstance(qty, bool) or not isinstance(qty, int) or qty <= 0:
            raise ValueError(f"item qty for {sku!r} must be a positive integer")
        if sku not in seen:
            order.append(sku)
            seen[sku] = 0
        seen[sku] += qty
    for sku in order:
        parsed.append(OrderItem(sku=sku, qty=seen[sku]))
    return parsed

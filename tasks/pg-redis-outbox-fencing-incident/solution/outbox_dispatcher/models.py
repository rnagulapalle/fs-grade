"""Domain models and lifecycle rules for order events."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

VALID_STATUSES = ("pending", "paid", "canceled", "refunded")
TERMINAL_STATUSES = frozenset({"canceled", "refunded"})
ALLOWED_TRANSITIONS: dict[str | None, frozenset[str]] = {
    None: frozenset({"pending", "paid"}),
    "pending": frozenset({"paid", "canceled"}),
    "paid": frozenset({"refunded", "canceled"}),
    "canceled": frozenset(),
    "refunded": frozenset(),
}


class DispatcherError(Exception):
    """Base error for the dispatch service."""


class InvalidEventError(DispatcherError):
    """Raised when an order event fails input or lifecycle validation."""


class StaleLeaseError(DispatcherError):
    """Raised when a worker attempts to commit or deliver after losing ownership."""


class SinkDeliveryError(DispatcherError):
    """Raised when downstream HTTP delivery fails."""


@dataclass(frozen=True)
class OrderEvent:
    event_id: str
    entity_id: str
    status: str
    version: int
    amount_cents: int
    idempotency_key: str | None = None

    def to_payload(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "entity_id": self.entity_id,
            "status": self.status,
            "version": int(self.version),
            "amount_cents": int(self.amount_cents),
        }

    @property
    def effective_idempotency_key(self) -> str:
        return self.idempotency_key or f"evt:{self.event_id}"


@dataclass(frozen=True)
class Lease:
    entity_id: str
    worker_id: str
    token: str
    epoch: int

"""HTTP clients for communicating with inventory and payments services."""
from __future__ import annotations

import json
import os
import socket
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

from .models import OrderItem


class ParticipantError(RuntimeError):
    """Base error for participant HTTP failures."""


class ParticipantRejectedError(ParticipantError):
    """Participant returned a 4xx business rejection (e.g. 409 Conflict)."""

    def __init__(self, status_code: int, body: dict[str, Any]) -> None:
        self.status_code = status_code
        self.body = body
        super().__init__(f"HTTP {status_code}: {body.get('error', 'rejected')}")


class ParticipantTransportError(ParticipantError):
    """Dropped connection or 5xx error communicating with participant."""


class ParticipantTimeoutError(ParticipantTransportError):
    """Request timed out waiting for participant response."""


def _http_json(
    method: str,
    url: str,
    payload: dict[str, Any] | None = None,
    *,
    timeout: float = 2.0,
) -> dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw) if raw else {}
        except Exception:
            body = {"error": raw}
        if 400 <= exc.code < 500:
            raise ParticipantRejectedError(exc.code, body) from exc
        raise ParticipantTransportError(f"HTTP {exc.code}: {body}") from exc
    except (TimeoutError, socket.timeout) as exc:
        raise ParticipantTimeoutError(str(exc)) from exc
    except URLError as exc:
        if isinstance(exc.reason, (TimeoutError, socket.timeout)):
            raise ParticipantTimeoutError(str(exc)) from exc
        raise ParticipantTransportError(str(exc)) from exc
    except (OSError, json.JSONDecodeError) as exc:
        raise ParticipantTransportError(str(exc)) from exc


class InventoryClient:
    def __init__(self, base_url: str | None = None, *, timeout: float = 2.0) -> None:
        url = (base_url or os.environ.get("INVENTORY_URL", "")).strip().rstrip("/")
        if not url:
            raise RuntimeError("INVENTORY_URL is not set")
        self.base_url = url
        self.timeout = timeout

    def reserve(self, order_id: str, items: list[OrderItem]) -> dict[str, Any]:
        return _http_json(
            "POST",
            f"{self.base_url}/v1/reservations/reserve",
            {"order_id": order_id, "items": [it.to_dict() for it in items]},
            timeout=self.timeout,
        )

    def commit(self, order_id: str) -> dict[str, Any]:
        return _http_json(
            "POST",
            f"{self.base_url}/v1/reservations/commit",
            {"order_id": order_id},
            timeout=self.timeout,
        )

    def release(self, order_id: str) -> dict[str, Any]:
        return _http_json(
            "POST",
            f"{self.base_url}/v1/reservations/release",
            {"order_id": order_id},
            timeout=self.timeout,
        )

    def list_skus(self) -> list[dict[str, Any]]:
        return list(_http_json("GET", f"{self.base_url}/v1/skus", timeout=self.timeout).get("skus", []))

    def list_reservations(self) -> list[dict[str, Any]]:
        return list(
            _http_json("GET", f"{self.base_url}/v1/reservations", timeout=self.timeout).get("reservations", [])
        )

    def get_reservation(self, order_id: str) -> dict[str, Any] | None:
        try:
            return _http_json(
                "GET",
                f"{self.base_url}/v1/reservations/{quote(order_id, safe='')}",
                timeout=self.timeout,
            )
        except ParticipantRejectedError as exc:
            if exc.status_code == 404:
                return None
            raise


class PaymentsClient:
    def __init__(self, base_url: str | None = None, *, timeout: float = 2.0) -> None:
        url = (base_url or os.environ.get("PAYMENTS_URL", "")).strip().rstrip("/")
        if not url:
            raise RuntimeError("PAYMENTS_URL is not set")
        self.base_url = url
        self.timeout = timeout

    def charge(self, order_id: str, customer_id: str, amount_cents: int) -> dict[str, Any]:
        return _http_json(
            "POST",
            f"{self.base_url}/v1/payments/charge",
            {"order_id": order_id, "customer_id": customer_id, "amount_cents": amount_cents},
            timeout=self.timeout,
        )

    def refund(self, order_id: str) -> dict[str, Any]:
        return _http_json(
            "POST",
            f"{self.base_url}/v1/payments/refund",
            {"order_id": order_id},
            timeout=self.timeout,
        )

    def list_wallets(self) -> list[dict[str, Any]]:
        return list(_http_json("GET", f"{self.base_url}/v1/wallets", timeout=self.timeout).get("wallets", []))

    def list_payments(self) -> list[dict[str, Any]]:
        return list(_http_json("GET", f"{self.base_url}/v1/payments", timeout=self.timeout).get("payments", []))

    def get_payment(self, order_id: str) -> dict[str, Any] | None:
        try:
            return _http_json(
                "GET",
                f"{self.base_url}/v1/payments/{quote(order_id, safe='')}",
                timeout=self.timeout,
            )
        except ParticipantRejectedError as exc:
            if exc.status_code == 404:
                return None
            raise

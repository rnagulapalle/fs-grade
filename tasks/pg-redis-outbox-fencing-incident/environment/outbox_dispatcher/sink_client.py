"""HTTP client for the downstream billing webhook sink."""
from __future__ import annotations

import json
import os
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from .models import OrderEvent, SinkDeliveryError, StaleLeaseError


def get_sink_url() -> str:
    url = os.environ.get("SINK_URL")
    if not url:
        raise RuntimeError("SINK_URL environment variable is required")
    return url.rstrip("/")


def post_event(
    event: OrderEvent,
    *,
    idempotency_key: str | None = None,
    writer_epoch: int | None = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    url = f"{get_sink_url()}/v1/events"
    headers = {"Content-Type": "application/json"}
    if idempotency_key is not None:
        headers["Idempotency-Key"] = idempotency_key
    if writer_epoch is not None:
        headers["X-Writer-Epoch"] = str(int(writer_epoch))

    body = json.dumps(event.to_payload()).encode("utf-8")
    req = Request(url, data=body, headers=headers, method="POST")
    try:
        with urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {"accepted": True}
    except HTTPError as exc:
        if exc.code == 409:
            raise StaleLeaseError(f"sink rejected stale write for {event.entity_id}") from exc
        raise SinkDeliveryError(f"sink HTTP {exc.code}: {exc.reason}") from exc
    except (URLError, OSError, ValueError) as exc:
        raise SinkDeliveryError(f"sink transport failure: {exc}") from exc


def list_entities(*, timeout: float = 5.0) -> list[dict[str, Any]]:
    url = f"{get_sink_url()}/v1/entities"
    req = Request(url, method="GET")
    with urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        return list(data.get("entities") or [])


def list_deliveries(*, timeout: float = 5.0) -> list[dict[str, Any]]:
    url = f"{get_sink_url()}/v1/deliveries"
    req = Request(url, method="GET")
    with urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        return list(data.get("deliveries") or [])

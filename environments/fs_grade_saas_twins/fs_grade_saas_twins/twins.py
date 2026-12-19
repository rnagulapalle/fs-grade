"""Deterministic stateful SaaS API twins driven by FetchSandbox's catalog_manifest.json.

Each twin mirrors the real scenario overrides, status codes, error envelopes, and
state transitions maintained in `backend/configs/<provider>/scenarios.yaml` with
zero live network calls and sub-millisecond deterministic execution for RLVR.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import hmac
import json
from pathlib import Path
from typing import Any

_MANIFEST_CACHE: dict[str, Any] | None = None


def load_catalog_manifest() -> dict[str, Any]:
    global _MANIFEST_CACHE
    if _MANIFEST_CACHE is None:
        path = Path(__file__).resolve().parent / "catalog_manifest.json"
        _MANIFEST_CACHE = json.loads(path.read_text(encoding="utf-8"))
    return _MANIFEST_CACHE


@dataclass
class TwinResponse:
    status: int
    body: dict[str, Any]
    headers: dict[str, str]


class StripeWebhookTwin:
    """Models FetchSandbox `stripe` scenarios: `signed_event_with_mutated_body` & `webhook_retries`."""

    def __init__(self, webhook_secret: str) -> None:
        self.webhook_secret = webhook_secret
        self.scenario_meta = load_catalog_manifest()["twins"]["stripe"]["scenario_specs"]

    def sign(self, raw_body: bytes, timestamp: int) -> str:
        signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
        sig = hmac.new(self.webhook_secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
        return f"t={timestamp},v1={sig}"

    def make_signed_delivery(
        self,
        payload_obj: dict[str, Any],
        timestamp: int,
        *,
        mutate_after_sign: bool = False,
        compact_original: bool = True,
    ) -> tuple[bytes, str]:
        """Sign original raw bytes; if `mutate_after_sign`, alter whitespace/field after signing."""
        raw_orig = (
            json.dumps(payload_obj, separators=(",", ":")).encode("utf-8")
            if compact_original
            else json.dumps(payload_obj, indent=2).encode("utf-8")
        )
        sig_header = self.sign(raw_orig, timestamp)
        if not mutate_after_sign:
            return raw_orig, sig_header
        # Mutate payload after signing (reproduces Stripe `signed_event_with_mutated_body`)
        mutated = dict(payload_obj)
        if isinstance(mutated.get("data"), dict):
            d = dict(mutated["data"])
            d["amount_cents"] = int(d.get("amount_cents", 0)) + 100
            mutated["data"] = d
        raw_mutated = json.dumps(mutated, separators=(",", ":")).encode("utf-8")
        return raw_mutated, sig_header


class PaddleApiTwin:
    """Models FetchSandbox `paddle` scenarios: `recovery_rate_limited` (429) & `recovery_server_error` (503)."""

    def __init__(
        self,
        transactions: dict[str, dict[str, Any]],
        *,
        fail_429_count: int = 0,
        fail_503_count: int = 0,
    ) -> None:
        self.transactions = {k: dict(v) for k, v in transactions.items()}
        self._rem_429 = fail_429_count
        self._rem_503 = fail_503_count
        self.call_log: list[tuple[str, str, int]] = []

    def get_transaction(self, txn_id: str) -> TwinResponse:
        if self._rem_429 > 0:
            self._rem_429 -= 1
            self.call_log.append(("get_transaction", txn_id, 429))
            return TwinResponse(
                429,
                {"error": {"code": "too_many_requests", "detail": "Temporary controlled provider failure"}},
                {"Retry-After": "0"},
            )
        if self._rem_503 > 0:
            self._rem_503 -= 1
            self.call_log.append(("get_transaction", txn_id, 503))
            return TwinResponse(
                503,
                {"error": {"code": "service_unavailable", "detail": "Temporary controlled provider failure"}},
                {},
            )
        txn = self.transactions.get(txn_id)
        if txn is None:
            self.call_log.append(("get_transaction", txn_id, 404))
            return TwinResponse(404, {"error": {"code": "not_found", "detail": f"Unknown txn {txn_id}"}}, {})
        self.call_log.append(("get_transaction", txn_id, 200))
        return TwinResponse(200, {"data": dict(txn)}, {})


class SlackWebApiTwin:
    """Models FetchSandbox `slack` scenarios: HTTP 200 `{"ok": false, "error": "channel_not_found"}` & 429."""

    def __init__(
        self,
        valid_channels: set[str],
        *,
        fail_429_once_channels: set[str] | None = None,
    ) -> None:
        self.valid_channels = set(valid_channels)
        self._rem_429 = set(fail_429_once_channels or set())
        self.posted_messages: list[dict[str, Any]] = []
        self.call_count = 0

    def post_message(self, channel: str, text: str) -> TwinResponse:
        self.call_count += 1
        if channel in self._rem_429:
            self._rem_429.remove(channel)
            return TwinResponse(429, {"ok": False, "error": "ratelimited"}, {"Retry-After": "0"})
        if channel not in self.valid_channels:
            # Signature Slack behavior: HTTP 200 with ok:false!
            return TwinResponse(200, {"ok": False, "error": "channel_not_found"}, {})
        ts = f"1766100000.{self.call_count:06d}"
        rec = {"channel": channel, "text": text, "ts": ts}
        self.posted_messages.append(rec)
        return TwinResponse(200, {"ok": True, "channel": channel, "ts": ts, "message": rec}, {})


class HubSpotCrmTwin:
    """Models FetchSandbox `hubspot` scenarios: 409 natural-key conflict & `write_not_verified` silent drift."""

    def __init__(
        self,
        initial_contacts: dict[str, dict[str, Any]] | None = None,
        *,
        drop_property_on_first_write: str | None = None,
    ) -> None:
        self._contacts_by_id: dict[str, dict[str, Any]] = {}
        self._email_to_id: dict[str, str] = {}
        self._next_id = 1001
        self._drop_prop = drop_property_on_first_write
        self._dropped_once: set[str] = set()
        self.create_calls = 0
        self.update_calls = 0
        self.get_calls = 0
        for rec in (initial_contacts or {}).values():
            cid = str(rec["id"])
            props = dict(rec["properties"])
            self._contacts_by_id[cid] = {"id": cid, "properties": props}
            if props.get("email"):
                self._email_to_id[props["email"].lower()] = cid

    def create_contact(self, properties: dict[str, Any]) -> TwinResponse:
        self.create_calls += 1
        email = str(properties.get("email", "")).strip().lower()
        if email and email in self._email_to_id:
            existing_id = self._email_to_id[email]
            return TwinResponse(
                409,
                {
                    "status": "error",
                    "category": "CONFLICT",
                    "message": f"Contact already exists. Existing ID: {existing_id}",
                    "existing_id": existing_id,
                },
                {},
            )
        cid = str(self._next_id)
        self._next_id += 1
        stored = dict(properties)
        # Reproduces `write_not_verified`: API returns 201 echoing input, but silently drops/corrupts one property in authoritative storage!
        echo = dict(properties)
        if self._drop_prop and self._drop_prop in stored and email not in self._dropped_once:
            self._dropped_once.add(email)
            stored[self._drop_prop] = ""
        self._contacts_by_id[cid] = {"id": cid, "properties": stored}
        if email:
            self._email_to_id[email] = cid
        return TwinResponse(201, {"id": cid, "properties": echo}, {})

    def update_contact(self, contact_id: str, properties: dict[str, Any]) -> TwinResponse:
        self.update_calls += 1
        rec = self._contacts_by_id.get(str(contact_id))
        if rec is None:
            return TwinResponse(404, {"status": "error", "category": "OBJECT_NOT_FOUND", "message": "Not found"}, {})
        rec["properties"].update(properties)
        return TwinResponse(200, {"id": rec["id"], "properties": dict(rec["properties"])}, {})

    def get_contact(self, contact_id: str) -> TwinResponse:
        self.get_calls += 1
        rec = self._contacts_by_id.get(str(contact_id))
        if rec is None:
            return TwinResponse(404, {"status": "error", "category": "OBJECT_NOT_FOUND", "message": "Not found"}, {})
        return TwinResponse(200, {"id": rec["id"], "properties": dict(rec["properties"])}, {})

    def find_by_email(self, email: str) -> TwinResponse:
        self.get_calls += 1
        cid = self._email_to_id.get(email.strip().lower())
        if cid is None:
            return TwinResponse(200, {"results": []}, {})
        rec = self._contacts_by_id[cid]
        return TwinResponse(200, {"results": [{"id": rec["id"], "properties": dict(rec["properties"])}]}, {})


class ResendEmailTwin:
    """Models FetchSandbox `resend` scenarios: `email_bounced`, `recipient_complained`, `recovery_rate_limited`, `accepted_response_loss`, `validation_error`."""

    def __init__(
        self,
        *,
        fail_429_once_keys: set[str] | None = None,
        drop_response_once_keys: set[str] | None = None,
        fail_422_keys: set[str] | None = None,
    ) -> None:
        self._rem_429 = set(fail_429_once_keys or set())
        self._rem_drop = set(drop_response_once_keys or set())
        self._fail_422 = set(fail_422_keys or set())
        self.sent_emails: list[dict[str, Any]] = []
        self._by_idem: dict[str, dict[str, Any]] = {}
        self.call_count = 0

    def send_email(self, *, to: str, subject: str, body: str, idempotency_key: str) -> TwinResponse:
        self.call_count += 1
        if idempotency_key in self._fail_422:
            return TwinResponse(
                422,
                {"name": "validation_error", "message": "Invalid recipient address"},
                {},
            )
        if idempotency_key in self._rem_429:
            self._rem_429.remove(idempotency_key)
            return TwinResponse(
                429,
                {"name": "rate_limit_exceeded", "message": "Temporary controlled provider failure"},
                {"Retry-After": "0"},
            )
        if idempotency_key in self._by_idem:
            rec = self._by_idem[idempotency_key]
            return TwinResponse(200, {"id": rec["id"], "replayed": True}, {})
        eid = f"re_{len(self.sent_emails) + 1:04d}"
        rec = {"id": eid, "to": to.lower(), "subject": subject, "body": body, "idempotency_key": idempotency_key}
        self.sent_emails.append(rec)
        self._by_idem[idempotency_key] = rec
        if idempotency_key in self._rem_drop:
            self._rem_drop.remove(idempotency_key)
            # Reproduces `accepted_response_loss`: provider sent it, caller got timeout/502!
            return TwinResponse(502, {"name": "response_lost", "message": "Upstream accepted send then connection reset"}, {})
        return TwinResponse(200, {"id": eid}, {})

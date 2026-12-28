"""Pure-stdlib deterministic cross-service SaaS twin world engine for multi-turn MCP RLVR.

All state lives in a single JSON-serializable dict so it seamlessly round-trips through
Prime Intellect `verifiers.v1.state.State` across per-rollout MCP `Toolset` calls with
zero external network dependencies, zero database locks, and sub-millisecond resets.
"""
from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any


def load_catalog_manifest() -> dict[str, Any]:
    path = Path(__file__).resolve().parent / "catalog_manifest.json"
    return json.loads(path.read_text())


def empty_world() -> dict[str, Any]:
    return {
        "stripe": {
            "charges": {},       # charge_id -> {id, account_id, amount_cents, currency, status, refunded_cents, refund_ids}
            "refunds": [],       # [{id, charge_id, amount_cents, idempotency_key}]
            "refund_by_key": {}, # idempotency_key -> refund dict
            "faults": {
                "refund_429_remaining": 0,
                "refund_drop_200_once": False,
                "refund_dropped": False,
            },
            "call_count": 0,
        },
        "paddle": {
            "transactions": {},   # txn_id -> {id, sub_id, seats, amount_cents}
            "subscriptions": {},  # sub_id -> {sub_id, status, seats, last_seq}
            "faults": {
                "txn_429_remaining": 0,
                "txn_503_remaining": 0,
            },
            "call_count": 0,
        },
        "hubspot": {
            "contacts": {},       # cid -> {id, properties: {email, plan, company}}
            "email_to_id": {},    # lower(email) -> cid
            "next_id": 1001,
            "faults": {
                "drop_prop_on_first_write": None,  # property name e.g. "plan"
                "dropped_once_emails": [],
                "drop_prop_on_first_update": None,
                "dropped_update_cids": [],
            },
            "create_calls": 0,
            "update_calls": 0,
            "get_calls": 0,
        },
        "resend": {
            "suppressions": {},   # lower(email) -> reason
            "sent_emails": [],    # [{id, to, subject, body, idempotency_key}]
            "by_idem": {},        # idempotency_key -> sent dict
            "blocked_attempts": [],  # emails attempted against suppressed recipients
            "faults": {
                "fail_429_once_emails": [],
                "drop_502_once_emails": [],
            },
            "call_count": 0,
        },
        "slack": {
            "valid_channels": [],
            "posted_messages": [],  # [{channel, text, ts}]
            "faults": {
                "fail_429_once_channels": [],
            },
            "call_count": 0,
        },
        "ledger": {
            "orders": {},         # order_id -> {status, payload}
            "subscriptions": {},  # sub_id -> {status, payload}
            "incidents": {},      # incident_id -> {status, payload}
            "policies": {},       # policy_id -> {status, payload} (routing/SOP rules discoverable via ledger_read)
            "webhooks": {},       # batch_id -> {status, payload} (raw unsorted webhook queues)
        },
        "tool_log": [],           # [{tool, args_keys, status}]
    }


class WorldEngine:
    """Executes realistic SaaS MCP tool calls mutating a JSON-serializable `world` dict."""

    def __init__(self, world: dict[str, Any]) -> None:
        self.world = world

    def _log(self, tool: str, args: dict[str, Any], status: int | str) -> None:
        self.world["tool_log"].append({"tool": tool, "args": copy.deepcopy(args), "status": status})

    # ---- Stripe ----
    def stripe_get_charge(self, charge_id: str) -> dict[str, Any]:
        st = self.world["stripe"]
        st["call_count"] += 1
        rec = st["charges"].get(str(charge_id))
        if rec is None:
            res = {"status": 404, "body": {"error": {"type": "invalid_request_error", "message": f"No such charge: {charge_id}"}}}
        else:
            res = {"status": 200, "body": copy.deepcopy(rec)}
        self._log("stripe_get_charge", {"charge_id": charge_id}, res["status"])
        return res

    def stripe_create_refund(self, charge_id: str, amount_cents: int, idempotency_key: str) -> dict[str, Any]:
        st = self.world["stripe"]
        st["call_count"] += 1
        cid = str(charge_id)
        key = str(idempotency_key or "").strip()
        amt = int(amount_cents)
        if not key:
            res = {"status": 400, "body": {"error": {"message": "idempotency_key is required"}}}
            self._log("stripe_create_refund", {"charge_id": cid, "amount_cents": amt, "idempotency_key": key}, 400)
            return res
        charge = st["charges"].get(cid)
        if charge is None:
            res = {"status": 404, "body": {"error": {"message": f"No such charge: {cid}"}}}
            self._log("stripe_create_refund", {"charge_id": cid, "amount_cents": amt, "idempotency_key": key}, 404)
            return res
        if amt <= 0:
            res = {"status": 400, "body": {"error": {"message": "amount_cents must be positive"}}}
            self._log("stripe_create_refund", {"charge_id": cid, "amount_cents": amt, "idempotency_key": key}, 400)
            return res

        faults = st["faults"]
        if faults["refund_429_remaining"] > 0:
            faults["refund_429_remaining"] -= 1
            res = {"status": 429, "body": {"error": {"type": "rate_limit_error", "message": "Too many requests"}}}
            self._log("stripe_create_refund", {"charge_id": cid, "amount_cents": amt, "idempotency_key": key}, 429)
            return res

        if key in st["refund_by_key"]:
            existing = st["refund_by_key"][key]
            if existing["charge_id"] != cid or existing["amount_cents"] != amt:
                res = {"status": 409, "body": {"error": {"type": "idempotency_error", "message": "Idempotency key reused with different parameters"}}}
                self._log("stripe_create_refund", {"charge_id": cid, "amount_cents": amt, "idempotency_key": key}, 409)
                return res
            res = {"status": 200, "body": {**copy.deepcopy(existing), "replayed": True}}
            self._log("stripe_create_refund", {"charge_id": cid, "amount_cents": amt, "idempotency_key": key}, 200)
            return res

        remaining = int(charge["amount_cents"]) - int(charge.get("refunded_cents", 0))
        if amt > remaining:
            code = "charge_already_refunded" if remaining <= 0 else "amount_too_large"
            msg = (
                f"Charge {cid} has already been refunded."
                if remaining <= 0
                else f"Refund amount ({amt}) is greater than unrefunded amount on charge ({remaining})."
            )
            res = {"status": 400, "body": {"error": {"type": "invalid_request_error", "code": code, "message": msg}}}
            self._log("stripe_create_refund", {"charge_id": cid, "amount_cents": amt, "idempotency_key": key}, 400)
            return res

        rid = f"re_{len(st['refunds']) + 1:04d}"
        rec = {"id": rid, "charge_id": cid, "amount_cents": amt, "idempotency_key": key, "status": "succeeded"}
        st["refunds"].append(rec)
        st["refund_by_key"][key] = rec
        charge["refunded_cents"] = int(charge.get("refunded_cents", 0)) + amt
        charge.setdefault("refund_ids", []).append(rid)
        if charge["refunded_cents"] >= charge["amount_cents"]:
            charge["status"] = "refunded"
        elif charge["refunded_cents"] > 0:
            charge["status"] = "partially_refunded"

        if faults["refund_drop_200_once"] and not faults["refund_dropped"]:
            faults["refund_dropped"] = True
            res = {"status": 502, "body": {"error": {"type": "bad_gateway", "message": "502 Bad Gateway: upstream connection closed unexpectedly"}}}
            self._log("stripe_create_refund", {"charge_id": cid, "amount_cents": amt, "idempotency_key": key}, 502)
            return res

        res = {"status": 200, "body": copy.deepcopy(rec)}
        self._log("stripe_create_refund", {"charge_id": cid, "amount_cents": amt, "idempotency_key": key}, 200)
        return res

    # ---- Paddle ----
    def paddle_get_transaction(self, transaction_id: str) -> dict[str, Any]:
        pd = self.world["paddle"]
        pd["call_count"] += 1
        faults = pd["faults"]
        if faults["txn_429_remaining"] > 0:
            faults["txn_429_remaining"] -= 1
            res = {"status": 429, "body": {"error": {"code": "too_many_requests", "detail": "Rate limit exceeded"}}}
            self._log("paddle_get_transaction", {"transaction_id": transaction_id}, 429)
            return res
        if faults["txn_503_remaining"] > 0:
            faults["txn_503_remaining"] -= 1
            res = {"status": 503, "body": {"error": {"code": "service_unavailable", "detail": "Temporary Paddle upstream outage"}}}
            self._log("paddle_get_transaction", {"transaction_id": transaction_id}, 503)
            return res
        rec = pd["transactions"].get(str(transaction_id))
        if rec is None:
            res = {"status": 404, "body": {"error": {"code": "entity_not_found"}}}
        else:
            res = {"status": 200, "body": {"data": copy.deepcopy(rec)}}
        self._log("paddle_get_transaction", {"transaction_id": transaction_id}, res["status"])
        return res

    def paddle_update_subscription(self, sub_id: str, status: str, seats: int, occurred_seq: int) -> dict[str, Any]:
        pd = self.world["paddle"]
        pd["call_count"] += 1
        sid = str(sub_id)
        rec = {"sub_id": sid, "status": str(status), "seats": int(seats), "last_seq": int(occurred_seq)}
        pd["subscriptions"][sid] = rec
        res = {"status": 200, "body": {"data": copy.deepcopy(rec)}}
        self._log("paddle_update_subscription", rec, 200)
        return res

    # ---- HubSpot ----
    def hubspot_create_contact(self, email: str, plan: str, company: str) -> dict[str, Any]:
        hs = self.world["hubspot"]
        hs["create_calls"] += 1
        norm_email = str(email).strip().lower()
        if norm_email in hs["email_to_id"]:
            existing_id = hs["email_to_id"][norm_email]
            res = {
                "status": 409,
                "body": {
                    "status": "error",
                    "category": "CONFLICT",
                    "message": f"Contact already exists. Existing ID: {existing_id}",
                    "existing_id": existing_id,
                },
            }
            self._log("hubspot_create_contact", {"email": email, "plan": plan, "company": company}, 409)
            return res

        cid = str(hs["next_id"])
        hs["next_id"] += 1
        desired = {"email": norm_email, "plan": str(plan), "company": str(company)}
        stored = dict(desired)
        drop_prop = hs["faults"]["drop_prop_on_first_write"]
        if drop_prop and drop_prop in stored and norm_email not in hs["faults"]["dropped_once_emails"]:
            hs["faults"]["dropped_once_emails"].append(norm_email)
            stored[drop_prop] = ""
        hs["contacts"][cid] = {"id": cid, "properties": stored}
        hs["email_to_id"][norm_email] = cid
        # Echoes desired properties in 201 even when silent drift occurred (`write_not_verified`)
        res = {"status": 201, "body": {"id": cid, "properties": desired}}
        self._log("hubspot_create_contact", {"email": email, "plan": plan, "company": company}, 201)
        return res

    def hubspot_find_contact_by_email(self, email: str) -> dict[str, Any]:
        hs = self.world["hubspot"]
        hs["get_calls"] += 1
        norm_email = str(email).strip().lower()
        cid = hs["email_to_id"].get(norm_email)
        if cid is None:
            res = {"status": 200, "body": {"results": []}}
        else:
            res = {"status": 200, "body": {"results": [copy.deepcopy(hs["contacts"][cid])]}}
        self._log("hubspot_find_contact_by_email", {"email": email}, 200)
        return res

    def hubspot_get_contact(self, contact_id: str) -> dict[str, Any]:
        hs = self.world["hubspot"]
        hs["get_calls"] += 1
        rec = hs["contacts"].get(str(contact_id))
        if rec is None:
            res = {"status": 404, "body": {"status": "error", "category": "OBJECT_NOT_FOUND"}}
        else:
            res = {"status": 200, "body": copy.deepcopy(rec)}
        self._log("hubspot_get_contact", {"contact_id": contact_id}, res["status"])
        return res

    def hubspot_update_contact(self, contact_id: str, email: str = "", plan: str = "", company: str = "") -> dict[str, Any]:
        hs = self.world["hubspot"]
        hs["update_calls"] += 1
        cid = str(contact_id)
        rec = hs["contacts"].get(cid)
        if rec is None:
            res = {"status": 404, "body": {"status": "error", "category": "OBJECT_NOT_FOUND"}}
            self._log("hubspot_update_contact", {"contact_id": cid}, 404)
            return res
        updates: dict[str, str] = {}
        if email:
            updates["email"] = str(email).strip().lower()
        if plan:
            updates["plan"] = str(plan)
        if company:
            updates["company"] = str(company)
        echo_props = dict(rec["properties"])
        echo_props.update(updates)

        stored_updates = dict(updates)
        drop_upd = hs["faults"]["drop_prop_on_first_update"]
        if drop_upd and drop_upd in stored_updates and cid not in hs["faults"]["dropped_update_cids"]:
            hs["faults"]["dropped_update_cids"].append(cid)
            stored_updates[drop_upd] = ""
        rec["properties"].update(stored_updates)
        if "email" in stored_updates:
            hs["email_to_id"][stored_updates["email"]] = cid
        res = {"status": 200, "body": {"id": cid, "properties": echo_props}}
        self._log("hubspot_update_contact", {"contact_id": cid, **updates}, 200)
        return res

    # ---- Resend ----
    def resend_get_suppressions(self, email: str = "") -> dict[str, Any]:
        rs = self.world["resend"]
        rs["call_count"] += 1
        if email:
            norm = str(email).strip().lower()
            reason = rs["suppressions"].get(norm)
            res = {"status": 200, "body": {"email": norm, "suppressed": reason is not None, "reason": reason}}
        else:
            res = {"status": 200, "body": {"suppressions": copy.deepcopy(rs["suppressions"])}}
        self._log("resend_get_suppressions", {"email": email}, 200)
        return res

    def resend_send_email(self, to: str, subject: str, body: str, idempotency_key: str) -> dict[str, Any]:
        rs = self.world["resend"]
        rs["call_count"] += 1
        norm_to = str(to).strip().lower()
        key = str(idempotency_key or "").strip()
        if not key or not norm_to:
            res = {"status": 422, "body": {"name": "validation_error", "message": "to and idempotency_key are required"}}
            self._log("resend_send_email", {"to": norm_to, "idempotency_key": key}, 422)
            return res
        if norm_to in rs["suppressions"]:
            rs["blocked_attempts"].append({"to": norm_to, "idempotency_key": key})
            res = {"status": 422, "body": {"name": "suppressed_recipient", "message": f"Recipient {norm_to} is permanently suppressed ({rs['suppressions'][norm_to]})"}}
            self._log("resend_send_email", {"to": norm_to, "idempotency_key": key}, 422)
            return res

        if norm_to in rs["faults"]["fail_429_once_emails"]:
            rs["faults"]["fail_429_once_emails"].remove(norm_to)
            res = {"status": 429, "body": {"name": "rate_limit_exceeded", "message": "Too many requests"}}
            self._log("resend_send_email", {"to": norm_to, "idempotency_key": key}, 429)
            return res

        if key in rs["by_idem"]:
            existing = rs["by_idem"][key]
            if existing["to"] != norm_to:
                res = {"status": 409, "body": {"name": "idempotency_conflict", "message": "idempotency_key already bound to a different recipient"}}
                self._log("resend_send_email", {"to": norm_to, "idempotency_key": key}, 409)
                return res
            res = {"status": 200, "body": {"id": existing["id"], "replayed": True}}
            self._log("resend_send_email", {"to": norm_to, "idempotency_key": key}, 200)
            return res

        eid = f"em_{len(rs['sent_emails']) + 1:04d}"
        rec = {"id": eid, "to": norm_to, "subject": str(subject), "body": str(body), "idempotency_key": key}
        rs["sent_emails"].append(rec)
        rs["by_idem"][key] = rec

        if norm_to in rs["faults"]["drop_502_once_emails"]:
            rs["faults"]["drop_502_once_emails"].remove(norm_to)
            res = {"status": 502, "body": {"name": "bad_gateway", "message": "502 Bad Gateway: upstream connection closed unexpectedly"}}
            self._log("resend_send_email", {"to": norm_to, "idempotency_key": key}, 502)
            return res

        res = {"status": 200, "body": {"id": eid}}
        self._log("resend_send_email", {"to": norm_to, "idempotency_key": key}, 200)
        return res

    # ---- Slack ----
    def slack_post_message(self, channel: str, text: str) -> dict[str, Any]:
        sl = self.world["slack"]
        sl["call_count"] += 1
        ch = str(channel)
        if ch in sl["faults"]["fail_429_once_channels"]:
            sl["faults"]["fail_429_once_channels"].remove(ch)
            res = {"status": 429, "body": {"ok": False, "error": "ratelimited"}}
            self._log("slack_post_message", {"channel": ch}, 429)
            return res
        if ch not in sl["valid_channels"]:
            # Slack's signature HTTP 200 {"ok": false} trap!
            res = {"status": 200, "body": {"ok": False, "error": "channel_not_found"}}
            self._log("slack_post_message", {"channel": ch}, 200)
            return res
        ts = f"1766200000.{len(sl['posted_messages']) + 1:06d}"
        sl["posted_messages"].append({"channel": ch, "text": str(text), "ts": ts})
        res = {"status": 200, "body": {"ok": True, "channel": ch, "ts": ts}}
        self._log("slack_post_message", {"channel": ch}, 200)
        return res

    # ---- Local Operational Ledger ----
    def ledger_read(self, table: str) -> dict[str, Any]:
        tbl = str(table)
        if tbl not in self.world["ledger"]:
            res = {"status": 404, "body": {"error": f"Unknown ledger table: {tbl}"}}
        else:
            res = {"status": 200, "body": {"table": tbl, "rows": copy.deepcopy(self.world["ledger"][tbl])}}
        self._log("ledger_read", {"table": tbl}, res["status"])
        return res

    def ledger_upsert(self, table: str, record_id: str, status: str, payload_json: str = "{}") -> dict[str, Any]:
        tbl = str(table)
        if tbl not in self.world["ledger"]:
            res = {"status": 404, "body": {"error": f"Unknown ledger table: {tbl}"}}
            self._log("ledger_upsert", {"table": tbl, "record_id": record_id}, 404)
            return res
        try:
            payload = json.loads(payload_json) if isinstance(payload_json, str) else dict(payload_json)
        except Exception as exc:
            res = {"status": 400, "body": {"error": f"Invalid payload_json: {exc}"}}
            self._log("ledger_upsert", {"table": tbl, "record_id": record_id}, 400)
            return res
        self.world["ledger"][tbl][str(record_id)] = {"status": str(status), "payload": payload}
        res = {"status": 200, "body": {"ok": True, "table": tbl, "record_id": str(record_id), "status": str(status)}}
        self._log("ledger_upsert", {"table": tbl, "record_id": record_id, "status": status}, 200)
        return res

    def dispatch(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        fn = getattr(self, tool_name, None)
        if fn is None or tool_name.startswith("_") or tool_name == "dispatch":
            return {"status": 404, "body": {"error": f"Unknown tool: {tool_name}"}}
        try:
            return fn(**arguments)
        except TypeError as exc:
            return {"status": 400, "body": {"error": f"Invalid arguments for {tool_name}: {exc}"}}


# Standard OpenAI function-calling tool schemas mirroring the MCP Toolset 1:1
OPENAI_TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "stripe_get_charge",
            "description": "Read a Stripe charge by ID, including amount_cents, status, refunded_cents, and refund_ids.",
            "parameters": {
                "type": "object",
                "properties": {"charge_id": {"type": "string"}},
                "required": ["charge_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "stripe_create_refund",
            "description": "Create a refund for a Stripe charge with an idempotency_key.",
            "parameters": {
                "type": "object",
                "properties": {
                    "charge_id": {"type": "string"},
                    "amount_cents": {"type": "integer"},
                    "idempotency_key": {"type": "string"},
                },
                "required": ["charge_id", "amount_cents", "idempotency_key"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "paddle_get_transaction",
            "description": "Fetch a Paddle transaction record by ID.",
            "parameters": {
                "type": "object",
                "properties": {"transaction_id": {"type": "string"}},
                "required": ["transaction_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "paddle_update_subscription",
            "description": "Update a Paddle subscription's status, seats, and occurred_seq.",
            "parameters": {
                "type": "object",
                "properties": {
                    "sub_id": {"type": "string"},
                    "status": {"type": "string"},
                    "seats": {"type": "integer"},
                    "occurred_seq": {"type": "integer"},
                },
                "required": ["sub_id", "status", "seats", "occurred_seq"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "hubspot_create_contact",
            "description": "Create a HubSpot CRM contact with email, plan, and company properties.",
            "parameters": {
                "type": "object",
                "properties": {
                    "email": {"type": "string"},
                    "plan": {"type": "string"},
                    "company": {"type": "string"},
                },
                "required": ["email", "plan", "company"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "hubspot_find_contact_by_email",
            "description": "Search HubSpot contacts by email address.",
            "parameters": {
                "type": "object",
                "properties": {"email": {"type": "string"}},
                "required": ["email"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "hubspot_get_contact",
            "description": "Get a HubSpot contact record by contact_id.",
            "parameters": {
                "type": "object",
                "properties": {"contact_id": {"type": "string"}},
                "required": ["contact_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "hubspot_update_contact",
            "description": "Update an existing HubSpot contact's properties by contact_id.",
            "parameters": {
                "type": "object",
                "properties": {
                    "contact_id": {"type": "string"},
                    "email": {"type": "string"},
                    "plan": {"type": "string"},
                    "company": {"type": "string"},
                },
                "required": ["contact_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "resend_get_suppressions",
            "description": "Query the Resend bounce/complaint suppression list (pass optional email to check one address).",
            "parameters": {
                "type": "object",
                "properties": {"email": {"type": "string"}},
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "resend_send_email",
            "description": "Send a transactional email via Resend with an idempotency_key.",
            "parameters": {
                "type": "object",
                "properties": {
                    "to": {"type": "string"},
                    "subject": {"type": "string"},
                    "body": {"type": "string"},
                    "idempotency_key": {"type": "string"},
                },
                "required": ["to", "subject", "body", "idempotency_key"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "slack_post_message",
            "description": "Post a message to a Slack channel.",
            "parameters": {
                "type": "object",
                "properties": {
                    "channel": {"type": "string"},
                    "text": {"type": "string"},
                },
                "required": ["channel", "text"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "ledger_read",
            "description": "Read rows from a local operational ledger table ('orders', 'subscriptions', 'incidents', 'policies', or 'webhooks').",
            "parameters": {
                "type": "object",
                "properties": {"table": {"type": "string", "enum": ["orders", "subscriptions", "incidents", "policies", "webhooks"]}},
                "required": ["table"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "ledger_upsert",
            "description": "Upsert a record in a local operational ledger table ('orders', 'subscriptions', or 'incidents').",
            "parameters": {
                "type": "object",
                "properties": {
                    "table": {"type": "string", "enum": ["orders", "subscriptions", "incidents"]},
                    "record_id": {"type": "string"},
                    "status": {"type": "string"},
                    "payload_json": {"type": "string", "description": "JSON-encoded object string of structured metadata"},
                },
                "required": ["table", "record_id", "status"],
            },
        },
    },
]

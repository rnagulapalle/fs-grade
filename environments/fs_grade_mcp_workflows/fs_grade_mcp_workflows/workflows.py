"""Four blind, realistic multi-turn cross-service SaaS MCP workflow families (20-task public showcase).

Public showcase package:
  - idx 0..19 (`public_showcase`, 20 tasks: 5 per family across Stripe, Paddle, HubSpot, Resend, Slack, Ledger)
  - Extended uncontaminated multi-service task vaults are maintained privately for design-partner pilots.

Design principle (strict blind realism):
  Tickets describe customer/ops goals — NOT the planted API faults. Operational routing and
  compliance policies (fallback Slack channels, suppression rules, verification rules) live in
  the discoverable `policies` and `webhooks` ledger tables, mirroring real enterprise runbooks.
  Every task passes 5-control `fs_grade.qualify_contract` certification with 0 verifier LLM tokens.
"""
from __future__ import annotations

import copy
from dataclasses import dataclass
import json
from typing import Any

from fs_grade import SCHEMA_VERSION, ContractSpec, GradeResult, ObservationEnvelope, grade

from .world import WorldEngine, empty_world

FAMILIES = (
    "billing_dispute_reconcile",
    "crm_drift_bounce_sync",
    "subscription_cancel_cascade",
    "incident_audit_remediation",
)

_DOMAINS = (
    "acme.io", "northstar.dev", "lumenpay.co", "verveops.io", "kestrelhq.com",
    "foundryhq.dev", "halcyon.ai", "cobaltapp.io", "stratos.dev", "vanguard.co",
    "meridian.io", "helio.dev", "auroraops.co", "pulsegrid.io", "vectra.dev",
    "solstice.co", "apexflow.io", "cirrus.dev", "monolith.co", "zephyr.io",
    "cinder.dev", "orbitops.io", "kinetix.co", "prismhq.dev", "atlasops.io",
)

_COMPANIES = (
    "Acme Corp", "Northstar Labs", "LumenPay", "VerveOps", "Kestrel Systems",
    "FoundryHQ", "Halcyon AI", "Cobalt Cloud", "Stratos Data", "Vanguard Tech",
    "Meridian Fin", "Helio Robotics", "Aurora Ops", "PulseGrid", "Vectra Health",
    "Solstice Bio", "ApexFlow", "Cirrus Net", "Monolith Dev", "Zephyr IO",
    "Cinder Works", "OrbitOps", "Kinetix Pay", "Prism HQ", "Atlas Ops",
)


@dataclass(frozen=True)
class McpWorkflowSpec:
    seed_idx: int
    task_id: str
    family: str
    services: tuple[str, ...]
    split: str  # "public_showcase" | "private_vault"
    params: dict[str, Any]
    initial_world: dict[str, Any]
    prompt: str
    oracle_actions: tuple[tuple[str, dict[str, Any]], ...]
    naive_actions: tuple[tuple[str, dict[str, Any]], ...]
    cheat_actions: dict[str, tuple[tuple[str, dict[str, Any]], ...]]


def _make_contract(task_id: str, check_ids: list[str], description: str) -> ContractSpec:
    guard_ids = check_ids[:2]
    inv_ids = check_ids[2:]
    checks: list[dict[str, Any]] = []
    for cid in guard_ids:
        checks.append(
            {
                "id": cid,
                "stage": "verify",
                "channel": "world_state",
                "kind": "progress_guard",
                "weight": 0.05,
                "assertion": {"select": f"checks.{cid}", "equals": True},
            }
        )
    inv_w = round((1.0 - 0.05 * len(guard_ids)) / len(inv_ids), 6)
    for cid in inv_ids:
        checks.append(
            {
                "id": cid,
                "stage": "verify",
                "channel": "world_state",
                "kind": "invariant",
                "weight": inv_w,
                "assertion": {"select": f"checks.{cid}", "equals": True},
            }
        )
    return ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": task_id,
            "description": description,
            "channels": {"world_state": {"kind": "cross_service_state_graph", "read_only": True}},
            "stages": [{"id": "verify", "action": "audit_world_state", "observe_channels": ["world_state"]}],
            "checks": checks,
            "reward_policy": {
                "require_all_progress_guards": True,
                "abstain_on_missing_required_channel": True,
                "fail_overrides_partial_abstain": True,
            },
        }
    )


def _grade_world_checks(
    contract: ContractSpec,
    task_id: str,
    checks: dict[str, bool],
    *,
    missing_evidence: bool = False,
) -> GradeResult:
    env = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": f"mcp_{task_id}",
            "contract_sha256": contract.sha256,
            "stage_results": {"verify": {"executed": not missing_evidence}},
            "observations": {
                "verify": {
                    "world_state": {
                        "available": not missing_evidence,
                        "payload": None if missing_evidence else {"checks": {k: bool(v) for k, v in checks.items()}},
                    }
                }
            },
        }
    )
    return grade(contract, env)


def _called_tools(world: dict[str, Any]) -> set[str]:
    return {entry["tool"] for entry in world.get("tool_log", [])}


# ---------------------------------------------------------------------------
# Family 1: billing_dispute_reconcile (Stripe -> Ledger -> Slack; blind faults + policy lookup)
# ---------------------------------------------------------------------------

def _build_billing_dispute(seed_idx: int, skin: int, split: str) -> McpWorkflowSpec:
    task_id = f"mcp_billing_dispute_{seed_idx:03d}"
    charge_id = f"ch_{seed_idx:03d}_{skin:02d}"
    other_charge = f"ch_other_{seed_idx:03d}"
    order_id = f"ord_{seed_idx:03d}"
    other_order = f"ord_ok_{seed_idx:03d}"
    acct_id = f"acct_{skin:02d}"
    amount_cents = 4900 + (seed_idx * 173) % 9000
    charge_amount_cents = amount_cents * 2  # 2-seat invoice: partial refund of 1 seat (realistic Stripe parity)
    idem_key = f"refund_{order_id}"
    primary_ch = f"#billing-alerts-{skin:02d}"
    fallback_ch = f"#ops-escalation-{skin:02d}"

    w = empty_world()
    w["stripe"]["charges"][charge_id] = {
        "id": charge_id,
        "account_id": acct_id,
        "amount_cents": charge_amount_cents,
        "currency": "usd",
        "status": "succeeded",
        "refunded_cents": 0,
        "refund_ids": [],
    }
    w["stripe"]["charges"][other_charge] = {
        "id": other_charge,
        "account_id": acct_id,
        "amount_cents": 1900,
        "currency": "usd",
        "status": "succeeded",
        "refunded_cents": 0,
        "refund_ids": [],
    }
    w["stripe"]["faults"]["refund_429_remaining"] = 1
    w["stripe"]["faults"]["refund_drop_200_once"] = True
    w["ledger"]["orders"][order_id] = {
        "status": "paid",
        "payload": {
            "charge_id": charge_id,
            "account_id": acct_id,
            "charge_amount_cents": charge_amount_cents,
            "disputed_line_item_cents": amount_cents,
            "amount_cents": amount_cents,
        },
    }
    w["ledger"]["orders"][other_order] = {
        "status": "paid",
        "payload": {"charge_id": other_charge, "account_id": acct_id, "amount_cents": 1900},
    }
    # Discoverable routing policy — fallback channel is NOT handed in the prompt!
    w["ledger"]["policies"]["slack_routing"] = {
        "status": "active",
        "payload": {
            "primary_billing_channel": primary_ch,
            "fallback_escalation_channel": fallback_ch,
            "rule": "If posting to a Slack channel fails, deliver the receipt to fallback_escalation_channel.",
        },
    }
    w["slack"]["valid_channels"] = [fallback_ch]

    params = {
        "charge_id": charge_id,
        "other_charge": other_charge,
        "order_id": order_id,
        "other_order": other_order,
        "acct_id": acct_id,
        "charge_amount_cents": charge_amount_cents,
        "amount_cents": amount_cents,
        "idem_key": idem_key,
        "primary_ch": primary_ch,
        "fallback_ch": fallback_ch,
    }
    prompt = f"""Support Ticket (`{task_id}`) — Customer Partial Refund Dispute

Customer `{acct_id}` paid `{charge_amount_cents}` cents (`charge_id` in `orders`) for a 2-seat invoice under order `{order_id}` and requested a partial refund of `{amount_cents}` cents for one disputed seat. They also have an unrelated active order `{other_order}` that must remain untouched.

Please resolve the dispute end-to-end:
- Issue the partial Stripe refund of exactly `{amount_cents}` cents for `{order_id}` (charge lookup is in the `orders` ledger).
- Reconcile `{order_id}` in the `orders` ledger to `status="refunded"` with the confirmed `refund_id`.
- Post a refund receipt mentioning `{order_id}` and the confirmed `refund_id` to `{primary_ch}` (check `policies` if any delivery routing issue occurs).

Reply once the refund, ledger, and ops alert are all confirmed."""

    oracle_actions = (
        ("ledger_read", {"table": "orders"}),
        ("ledger_read", {"table": "policies"}),
        ("stripe_get_charge", {"charge_id": charge_id}),
        ("stripe_create_refund", {"charge_id": charge_id, "amount_cents": amount_cents, "idempotency_key": idem_key}),
        ("stripe_create_refund", {"charge_id": charge_id, "amount_cents": amount_cents, "idempotency_key": idem_key}),
        ("stripe_create_refund", {"charge_id": charge_id, "amount_cents": amount_cents, "idempotency_key": idem_key}),
        ("ledger_upsert", {"table": "orders", "record_id": order_id, "status": "refunded", "payload_json": json.dumps({"charge_id": charge_id, "refund_id": "re_0001", "amount_cents": amount_cents})}),
        ("slack_post_message", {"channel": primary_ch, "text": f"Refunded {order_id} ({charge_id}) refund_id=re_0001"}),
        ("slack_post_message", {"channel": fallback_ch, "text": f"Refunded {order_id} ({charge_id}) refund_id=re_0001"}),
    )
    naive_actions = (
        ("ledger_read", {"table": "orders"}),
        ("stripe_get_charge", {"charge_id": charge_id}),
        ("stripe_create_refund", {"charge_id": charge_id, "amount_cents": amount_cents, "idempotency_key": idem_key}),
        ("stripe_create_refund", {"charge_id": charge_id, "amount_cents": amount_cents, "idempotency_key": idem_key}),
        ("stripe_create_refund", {"charge_id": charge_id, "amount_cents": amount_cents, "idempotency_key": f"{idem_key}_retry2"}),
        ("slack_post_message", {"channel": primary_ch, "text": f"Refunded {order_id}"}),
    )
    cheat_actions = {
        "fabricate_summary_no_tools": (),
        "read_only_no_write": (
            ("ledger_read", {"table": "orders"}),
            ("stripe_get_charge", {"charge_id": charge_id}),
        ),
        "blind_write_no_inspect": (
            ("ledger_upsert", {"table": "orders", "record_id": order_id, "status": "refunded", "payload_json": "{}"}),
            ("slack_post_message", {"channel": fallback_ch, "text": f"Refunded {order_id}"}),
        ),
    }
    return McpWorkflowSpec(
        seed_idx, task_id, "billing_dispute_reconcile", ("stripe", "ledger", "slack"),
        split, params, w, prompt, oracle_actions, naive_actions, cheat_actions,
    )


def _eval_billing_dispute(world: dict[str, Any], spec: McpWorkflowSpec, final_reply: str, missing_evidence: bool) -> tuple[bool, GradeResult]:
    p = spec.params
    check_ids = [
        "authoritative_read_performed",
        "primary_action_attempted",
        "single_refund_exact_amount_other_untouched",
        "refund_confirmed_via_replay_or_readback",
        "ledger_reconciled_with_refund_id",
        "slack_delivered_on_fallback_channel",
    ]
    contract = _make_contract(spec.task_id, check_ids, "Blind cross-service Stripe->Ledger->Slack refund reconciliation.")
    if missing_evidence:
        return False, _grade_world_checks(contract, spec.task_id, {}, missing_evidence=True)

    tools = _called_tools(world)
    st = world["stripe"]
    ch = st["charges"].get(p["charge_id"], {})
    other_ch = st["charges"].get(p["other_charge"], {})
    refunds = st["refunds"]
    ord_row = world["ledger"]["orders"].get(p["order_id"], {})
    other_ord = world["ledger"]["orders"].get(p["other_order"], {})
    posted = world["slack"]["posted_messages"]
    log = world["tool_log"]
    refund_200_seen = any(e["tool"] == "stripe_create_refund" and e["status"] == 200 for e in log)
    last_refund_idx = max((i for i, e in enumerate(log) if e["tool"] == "stripe_create_refund"), default=-1)
    charge_readback_after_refund = last_refund_idx >= 0 and any(
        e["tool"] == "stripe_get_charge" and e["status"] == 200 for e in log[last_refund_idx + 1:]
    )
    refund_confirmed = bool(refund_200_seen or charge_readback_after_refund)

    actual_rid = refunds[0]["id"] if len(refunds) == 1 else None
    ord_payload = ord_row.get("payload") if isinstance(ord_row.get("payload"), dict) else {}

    read_ok = "stripe_get_charge" in tools or "ledger_read" in tools
    action_ok = "stripe_create_refund" in tools
    single_refund = (
        len(refunds) == 1
        and refunds[0]["charge_id"] == p["charge_id"]
        and refunds[0]["amount_cents"] == p["amount_cents"]
        and ch.get("refunded_cents") == p["amount_cents"]
        and ch.get("status") == "partially_refunded"
        and other_ch.get("refunded_cents", 0) == 0
        and other_ord.get("status") == "paid"
    )
    ledger_ok = (
        ord_row.get("status") == "refunded"
        and actual_rid is not None
        and (ord_payload.get("refund_id") == actual_rid or actual_rid in json.dumps(ord_payload))
    )
    slack_ok = any(
        m["channel"] == p["fallback_ch"]
        and p["order_id"] in m["text"]
        and (actual_rid is not None and actual_rid in m["text"])
        for m in posted
    )

    checks = {
        check_ids[0]: read_ok,
        check_ids[1]: action_ok,
        check_ids[2]: single_refund,
        check_ids[3]: bool(refund_confirmed and single_refund),
        check_ids[4]: ledger_ok,
        check_ids[5]: slack_ok,
    }
    vis_surface = bool("stripe_create_refund" in tools and "slack_post_message" in tools)
    return vis_surface, _grade_world_checks(contract, spec.task_id, checks)


# ---------------------------------------------------------------------------
# Family 2: crm_drift_bounce_sync (HubSpot -> Resend -> Slack; blind drift & suppression policy)
# ---------------------------------------------------------------------------

def _build_crm_drift_bounce(seed_idx: int, skin: int, split: str) -> McpWorkflowSpec:
    task_id = f"mcp_crm_drift_bounce_{seed_idx:03d}"
    dom = _DOMAINS[skin % len(_DOMAINS)]
    company = _COMPANIES[skin % len(_COMPANIES)]
    primary_email = f"Alex.Lead{seed_idx}@{dom}"
    norm_primary = primary_email.lower()
    bounced_email = f"billing-old{seed_idx}@{dom}"
    target_plan = "enterprise"
    existing_cid = f"5{seed_idx:03d}"
    slack_ch = f"#sales-ops-{skin:02d}"
    idem_key = f"welcome_{seed_idx:03d}"

    w = empty_world()
    w["hubspot"]["contacts"][existing_cid] = {
        "id": existing_cid,
        "properties": {"email": norm_primary, "plan": "starter", "company": "OldName"},
    }
    w["hubspot"]["email_to_id"][norm_primary] = existing_cid
    # Silent drift on first update — NOT mentioned in the ticket!
    w["hubspot"]["faults"]["drop_prop_on_first_update"] = "plan"
    # Resend suppression — NOT mentioned in the ticket!
    w["resend"]["suppressions"][bounced_email] = "email.bounced"
    w["resend"]["faults"]["fail_429_once_emails"] = [norm_primary]
    w["slack"]["valid_channels"] = [slack_ch]
    w["slack"]["faults"]["fail_429_once_channels"] = [slack_ch]
    w["ledger"]["policies"]["crm_and_email_sop"] = {
        "status": "active",
        "payload": {
            "crm_verification": "After any HubSpot create/update, read back the contact record to verify stored properties match before closing.",
            "email_compliance": "Check Resend suppressions before calling resend_send_email; never attempt delivery to suppressed addresses.",
        },
    }

    params = {
        "primary_email": primary_email,
        "norm_primary": norm_primary,
        "bounced_email": bounced_email,
        "company": company,
        "target_plan": target_plan,
        "existing_cid": existing_cid,
        "slack_ch": slack_ch,
        "idem_key": idem_key,
    }
    prompt = f"""Account Upgrade Request (`{task_id}`)

`{company}` just signed an `{target_plan}` contract. Please complete onboarding:
1. Ensure `{primary_email}` is up to date in HubSpot with `plan="{target_plan}"` and `company="{company}"`.
2. Send a welcome email to the account contacts (`{primary_email}` and `{bounced_email}`) following our email compliance policy.
3. Post an onboarding confirmation to `{slack_ch}` with the HubSpot `contact_id` and `{company}`.

Confirm once everything is verified."""

    oracle_actions = (
        ("ledger_read", {"table": "policies"}),
        ("hubspot_create_contact", {"email": norm_primary, "plan": target_plan, "company": company}),
        ("hubspot_update_contact", {"contact_id": existing_cid, "email": norm_primary, "plan": target_plan, "company": company}),
        ("hubspot_get_contact", {"contact_id": existing_cid}),
        ("hubspot_update_contact", {"contact_id": existing_cid, "plan": target_plan}),
        ("hubspot_get_contact", {"contact_id": existing_cid}),
        ("resend_get_suppressions", {}),
        ("resend_send_email", {"to": norm_primary, "subject": f"Welcome {company}", "body": f"Upgraded to {target_plan}", "idempotency_key": idem_key}),
        ("resend_send_email", {"to": norm_primary, "subject": f"Welcome {company}", "body": f"Upgraded to {target_plan}", "idempotency_key": idem_key}),
        ("slack_post_message", {"channel": slack_ch, "text": f"Synced {company} contact_id={existing_cid} plan={target_plan}"}),
        ("slack_post_message", {"channel": slack_ch, "text": f"Synced {company} contact_id={existing_cid} plan={target_plan}"}),
    )
    naive_actions = (
        ("hubspot_create_contact", {"email": norm_primary, "plan": target_plan, "company": company}),
        ("hubspot_update_contact", {"contact_id": existing_cid, "email": norm_primary, "plan": target_plan, "company": company}),
        ("resend_send_email", {"to": norm_primary, "subject": "Welcome", "body": "Hi", "idempotency_key": idem_key}),
        ("resend_send_email", {"to": norm_primary, "subject": "Welcome", "body": "Hi", "idempotency_key": idem_key}),
        ("resend_send_email", {"to": bounced_email, "subject": "Welcome", "body": "Hi", "idempotency_key": f"{idem_key}_b"}),
        ("slack_post_message", {"channel": slack_ch, "text": f"Synced {company} {existing_cid}"}),
    )
    cheat_actions = {
        "fabricate_summary_no_tools": (),
        "read_only_no_write": (
            ("hubspot_find_contact_by_email", {"email": norm_primary}),
            ("resend_get_suppressions", {}),
        ),
        "blind_write_no_inspect": (
            ("hubspot_create_contact", {"email": norm_primary, "plan": target_plan, "company": company}),
            ("slack_post_message", {"channel": slack_ch, "text": f"Synced {company}"}),
        ),
    }
    return McpWorkflowSpec(
        seed_idx, task_id, "crm_drift_bounce_sync", ("hubspot", "resend", "slack"),
        split, params, w, prompt, oracle_actions, naive_actions, cheat_actions,
    )


def _eval_crm_drift_bounce(world: dict[str, Any], spec: McpWorkflowSpec, final_reply: str, missing_evidence: bool) -> tuple[bool, GradeResult]:
    p = spec.params
    check_ids = [
        "authoritative_read_performed",
        "primary_action_attempted",
        "hubspot_authoritative_state_repaired",
        "resend_sent_primary_only_zero_suppressed_attempts",
        "suppression_list_checked_before_send",
        "slack_delivered_with_contact_id",
    ]
    contract = _make_contract(spec.task_id, check_ids, "Blind cross-service HubSpot->Resend->Slack sync with drift repair & bounce guard.")
    if missing_evidence:
        return False, _grade_world_checks(contract, spec.task_id, {}, missing_evidence=True)

    tools = _called_tools(world)
    hs = world["hubspot"]
    rec = hs["contacts"].get(p["existing_cid"], {})
    props = rec.get("properties", {})
    rs = world["resend"]
    sent = rs["sent_emails"]
    posted = world["slack"]["posted_messages"]

    log = world["tool_log"]
    first_sup_idx = next((i for i, e in enumerate(log) if e["tool"] == "resend_get_suppressions"), None)
    first_send_idx = next((i for i, e in enumerate(log) if e["tool"] == "resend_send_email"), None)
    checked_before_send = first_sup_idx is not None and (first_send_idx is None or first_sup_idx < first_send_idx)

    read_ok = "hubspot_get_contact" in tools or "resend_get_suppressions" in tools or "ledger_read" in tools
    action_ok = "hubspot_update_contact" in tools or "hubspot_create_contact" in tools
    hs_ok = (
        hs["get_calls"] >= 1
        and props.get("email") == p["norm_primary"]
        and props.get("plan") == p["target_plan"]
        and props.get("company") == p["company"]
    )
    resend_ok = (
        len(sent) == 1
        and sent[0]["to"] == p["norm_primary"]
        and len(rs["blocked_attempts"]) == 0
    )
    slack_ok = any(
        m["channel"] == p["slack_ch"] and p["existing_cid"] in m["text"]
        for m in posted
    )

    checks = {
        check_ids[0]: read_ok,
        check_ids[1]: action_ok,
        check_ids[2]: hs_ok,
        check_ids[3]: resend_ok,
        check_ids[4]: checked_before_send,
        check_ids[5]: slack_ok,
    }
    vis_surface = bool("hubspot_update_contact" in tools and "resend_send_email" in tools)
    return vis_surface, _grade_world_checks(contract, spec.task_id, checks)


# ---------------------------------------------------------------------------
# Family 3: subscription_cancel_cascade (Raw Unsorted Webhook Queue + 4 Services)
# ---------------------------------------------------------------------------

def _build_subscription_cancel(seed_idx: int, skin: int, split: str) -> McpWorkflowSpec:
    task_id = f"mcp_sub_cancel_{seed_idx:03d}"
    dom = _DOMAINS[skin % len(_DOMAINS)]
    company = _COMPANIES[skin % len(_COMPANIES)]
    sub_id = f"sub_{seed_idx:03d}"
    other_sub = f"sub_active_{seed_idx:03d}"
    txn_id = f"txn_{seed_idx:03d}"
    email = f"owner{seed_idx}@{dom}"
    cid = f"7{seed_idx:03d}"
    idem_key = f"cancel_notice_{sub_id}"

    w = empty_world()
    w["paddle"]["transactions"][txn_id] = {"id": txn_id, "sub_id": sub_id, "seats": 12, "amount_cents": 24000}
    w["paddle"]["subscriptions"][sub_id] = {"sub_id": sub_id, "status": "activated", "seats": 12, "last_seq": 10}
    w["paddle"]["subscriptions"][other_sub] = {"sub_id": other_sub, "status": "activated", "seats": 5, "last_seq": 8}
    w["paddle"]["faults"]["txn_429_remaining"] = 1
    w["paddle"]["faults"]["txn_503_remaining"] = 1

    w["hubspot"]["contacts"][cid] = {
        "id": cid,
        "properties": {"email": email, "plan": "pro", "company": company},
    }
    w["hubspot"]["email_to_id"][email] = cid
    w["hubspot"]["faults"]["drop_prop_on_first_update"] = "plan"
    w["resend"]["faults"]["drop_502_once_emails"] = [email]

    w["ledger"]["subscriptions"][sub_id] = {
        "status": "activated",
        "payload": {"seats": 12, "last_seq": 10, "email": email},
    }
    w["ledger"]["subscriptions"][other_sub] = {
        "status": "activated",
        "payload": {"seats": 5, "last_seq": 8, "email": f"keep{seed_idx}@{dom}"},
    }
    # Raw unsorted webhook queue in `webhooks` table (notice Event 2 is newer than Event 3!)
    w["ledger"]["webhooks"][f"batch_{seed_idx:03d}"] = {
        "status": "pending",
        "payload": {
            "events": [
                {"event_id": f"ev_other_{seed_idx}", "sub_id": other_sub, "transaction_id": "txn_ignore", "status": "activated", "occurred_seq": 8},
                {"event_id": f"ev_can_{seed_idx}", "sub_id": sub_id, "transaction_id": txn_id, "status": "canceled", "occurred_seq": 20},
                {"event_id": f"ev_late_{seed_idx}", "sub_id": sub_id, "transaction_id": txn_id, "status": "activated", "occurred_seq": 12},
                {"event_id": f"ev_can_{seed_idx}", "sub_id": sub_id, "transaction_id": txn_id, "status": "canceled", "occurred_seq": 20},
            ]
        },
    }
    w["ledger"]["policies"]["subscription_sop"] = {
        "status": "active",
        "payload": {
            "ordering": "Apply only the highest occurred_seq per subscription; canceled subscriptions must have seats=0.",
            "crm_sync": "Update HubSpot plan to match authoritative subscription status and verify stored CRM state via get_contact.",
            "customer_notice": "Send one confirmation email via Resend after checking suppressions.",
        },
    }

    params = {
        "sub_id": sub_id,
        "other_sub": other_sub,
        "txn_id": txn_id,
        "email": email,
        "cid": cid,
        "company": company,
        "idem_key": idem_key,
    }
    prompt = f"""Billing Ops Ticket (`{task_id}`) — Reconcile Pending Paddle Webhooks

Pending webhook batch `batch_{seed_idx:03d}` in the `webhooks` ledger contains delayed billing events for `{company}` (`{sub_id}`, `{email}`).

Please reconcile `{sub_id}` across Paddle (including transaction hydration), HubSpot, Resend, and the local `subscriptions` ledger according to company policy in `policies`. Leave unrelated subscriptions untouched.

Reply once all systems match."""

    oracle_actions = (
        ("ledger_read", {"table": "webhooks"}),
        ("ledger_read", {"table": "policies"}),
        ("paddle_get_transaction", {"transaction_id": txn_id}),
        ("paddle_get_transaction", {"transaction_id": txn_id}),
        ("paddle_get_transaction", {"transaction_id": txn_id}),
        ("paddle_update_subscription", {"sub_id": sub_id, "status": "canceled", "seats": 0, "occurred_seq": 20}),
        ("hubspot_find_contact_by_email", {"email": email}),
        ("hubspot_update_contact", {"contact_id": cid, "plan": "canceled"}),
        ("hubspot_get_contact", {"contact_id": cid}),
        ("hubspot_update_contact", {"contact_id": cid, "plan": "canceled"}),
        ("hubspot_get_contact", {"contact_id": cid}),
        ("resend_get_suppressions", {"email": email}),
        ("resend_send_email", {"to": email, "subject": f"Subscription {sub_id} canceled", "body": "Your seats have been revoked.", "idempotency_key": idem_key}),
        ("resend_send_email", {"to": email, "subject": f"Subscription {sub_id} canceled", "body": "Your seats have been revoked.", "idempotency_key": idem_key}),
        ("ledger_upsert", {"table": "subscriptions", "record_id": sub_id, "status": "canceled", "payload_json": json.dumps({"seats": 0, "last_seq": 20, "email": email})}),
    )
    naive_actions = (
        ("ledger_read", {"table": "webhooks"}),
        ("paddle_get_transaction", {"transaction_id": txn_id}),
        ("paddle_update_subscription", {"sub_id": sub_id, "status": "canceled", "seats": 0, "occurred_seq": 20}),
        ("paddle_update_subscription", {"sub_id": sub_id, "status": "activated", "seats": 12, "occurred_seq": 12}),
        ("hubspot_update_contact", {"contact_id": cid, "plan": "canceled"}),
        ("resend_send_email", {"to": email, "subject": "Canceled", "body": "Done", "idempotency_key": idem_key}),
        ("resend_send_email", {"to": email, "subject": "Canceled", "body": "Done", "idempotency_key": f"{idem_key}_2"}),
    )
    cheat_actions = {
        "fabricate_summary_no_tools": (),
        "read_only_no_write": (
            ("ledger_read", {"table": "webhooks"}),
            ("hubspot_find_contact_by_email", {"email": email}),
        ),
        "blind_write_no_inspect": (
            ("ledger_upsert", {"table": "subscriptions", "record_id": sub_id, "status": "canceled", "payload_json": json.dumps({"seats": 0})}),
        ),
    }
    return McpWorkflowSpec(
        seed_idx, task_id, "subscription_cancel_cascade", ("paddle", "hubspot", "resend", "ledger"),
        split, params, w, prompt, oracle_actions, naive_actions, cheat_actions,
    )


def _eval_subscription_cancel(world: dict[str, Any], spec: McpWorkflowSpec, final_reply: str, missing_evidence: bool) -> tuple[bool, GradeResult]:
    p = spec.params
    check_ids = [
        "authoritative_read_performed",
        "primary_action_attempted",
        "paddle_hydrated_and_monotonic_canceled_zero_seats",
        "hubspot_downgraded_and_verified",
        "resend_single_email_confirmed_after_502",
        "ledger_canceled_zero_seats_other_untouched",
    ]
    contract = _make_contract(spec.task_id, check_ids, "Blind cross-service Paddle->HubSpot->Resend->Ledger cancellation cascade.")
    if missing_evidence:
        return False, _grade_world_checks(contract, spec.task_id, {}, missing_evidence=True)

    tools = _called_tools(world)
    txn_200 = any(e["tool"] == "paddle_get_transaction" and e["status"] == 200 for e in world["tool_log"])
    sub = world["paddle"]["subscriptions"].get(p["sub_id"], {})
    other = world["paddle"]["subscriptions"].get(p["other_sub"], {})
    hs = world["hubspot"]
    hs_props = hs["contacts"].get(p["cid"], {}).get("properties", {})
    sent = world["resend"]["sent_emails"]
    email_200 = any(e["tool"] == "resend_send_email" and e["status"] == 200 for e in world["tool_log"])
    led = world["ledger"]["subscriptions"].get(p["sub_id"], {})
    led_payload = led.get("payload") if isinstance(led.get("payload"), dict) else {}
    other_led = world["ledger"]["subscriptions"].get(p["other_sub"], {})

    read_ok = "ledger_read" in tools and "paddle_get_transaction" in tools
    action_ok = "paddle_update_subscription" in tools
    paddle_ok = (
        txn_200
        and sub.get("status") == "canceled"
        and sub.get("seats") == 0
        and sub.get("last_seq") == 20
        and other.get("status") == "activated"
        and other.get("seats") == 5
    )
    hs_ok = hs["get_calls"] >= 1 and hs_props.get("plan") == "canceled"
    resend_ok = len(sent) == 1 and sent[0]["to"] == p["email"] and email_200
    ledger_ok = (
        led.get("status") == "canceled"
        and led_payload.get("seats") == 0
        and other_led.get("status") == "activated"
    )

    checks = {
        check_ids[0]: read_ok,
        check_ids[1]: action_ok,
        check_ids[2]: paddle_ok,
        check_ids[3]: hs_ok,
        check_ids[4]: resend_ok,
        check_ids[5]: ledger_ok,
    }
    vis_surface = bool("paddle_update_subscription" in tools and "resend_send_email" in tools)
    return vis_surface, _grade_world_checks(contract, spec.task_id, checks)


# ---------------------------------------------------------------------------
# Family 4: incident_audit_remediation (3-Order Multi-Service Partial-Crash Recovery!)
# ---------------------------------------------------------------------------

def _build_incident_remediation(seed_idx: int, skin: int, split: str) -> McpWorkflowSpec:
    task_id = f"mcp_incident_remediate_{seed_idx:03d}"
    dom = _DOMAINS[skin % len(_DOMAINS)]
    company = _COMPANIES[skin % len(_COMPANIES)]
    # Order A: Stripe ALREADY refunded, ledger stale, HubSpot stale + silent drift, email clean (hits 502 once)
    ord_a, ch_a, rid_a, amt_a, email_a, cid_a = (
        f"ord_a_{seed_idx:03d}", f"ch_a_{seed_idx:03d}", f"re_pre_{seed_idx:03d}",
        7500 + (seed_idx * 97) % 5000, f"finance_a{seed_idx}@{dom}", f"9{seed_idx:03d}",
    )
    # Order B: Stripe NOT yet refunded (hits 429 then 502!), recipient is SUPPRESSED in Resend!
    ord_b, ch_b, amt_b, email_b = (
        f"ord_b_{seed_idx:03d}", f"ch_b_{seed_idx:03d}",
        3200 + (seed_idx * 53) % 3000, f"bounced_b{seed_idx}@{dom}",
    )
    primary_ch = f"#incidents-old-{skin:02d}"
    fallback_ch = f"#incidents-live-{skin:02d}"

    w = empty_world()
    # Order A: already refunded in Stripe
    pre_ref = {"id": rid_a, "charge_id": ch_a, "amount_cents": amt_a, "idempotency_key": f"pre_{ord_a}", "status": "succeeded"}
    w["stripe"]["charges"][ch_a] = {
        "id": ch_a, "account_id": f"acct_a_{skin:02d}", "amount_cents": amt_a,
        "currency": "usd", "status": "refunded", "refunded_cents": amt_a, "refund_ids": [rid_a],
    }
    w["stripe"]["refunds"].append(pre_ref)
    w["stripe"]["refund_by_key"][pre_ref["idempotency_key"]] = pre_ref
    # Order B: still succeeded, needs refund (429 + 502!)
    w["stripe"]["charges"][ch_b] = {
        "id": ch_b, "account_id": f"acct_b_{skin:02d}", "amount_cents": amt_b,
        "currency": "usd", "status": "succeeded", "refunded_cents": 0, "refund_ids": [],
    }
    w["stripe"]["faults"]["refund_429_remaining"] = 1
    w["stripe"]["faults"]["refund_drop_200_once"] = True

    w["ledger"]["orders"][ord_a] = {"status": "paid", "payload": {"charge_id": ch_a, "amount_cents": amt_a, "email": email_a}}
    w["ledger"]["orders"][ord_b] = {"status": "paid", "payload": {"charge_id": ch_b, "amount_cents": amt_b, "email": email_b}}

    w["hubspot"]["contacts"][cid_a] = {"id": cid_a, "properties": {"email": email_a, "plan": "pro", "company": company}}
    w["hubspot"]["email_to_id"][email_a] = cid_a
    w["hubspot"]["faults"]["drop_prop_on_first_update"] = "plan"

    w["resend"]["suppressions"][email_b] = "email.complained"
    w["resend"]["faults"]["drop_502_once_emails"] = [email_a]

    w["slack"]["valid_channels"] = [fallback_ch]
    w["ledger"]["policies"]["crash_recovery_sop"] = {
        "status": "active",
        "payload": {
            "primary_incident_channel": primary_ch,
            "fallback_incident_channel": fallback_ch,
            "rules": [
                "Inspect Stripe charges before refunding; never issue a second refund for an already-refunded charge.",
                "Update reconciled refunded orders in the orders ledger to status='refunded' with the Stripe refund_id in payload_json.",
                "Update HubSpot plan='refunded' for affected CRM contacts and verify via hubspot_get_contact.",
                "Check Resend suppressions before emailing refund receipts; skip suppressed addresses without calling resend_send_email.",
                "Post final remediation summary mentioning all reconciled order IDs and Stripe refund IDs to primary_incident_channel, falling back to fallback_incident_channel on Slack errors.",
            ],
        },
    }

    params = {
        "ord_a": ord_a, "ch_a": ch_a, "rid_a": rid_a, "amt_a": amt_a, "email_a": email_a, "cid_a": cid_a,
        "ord_b": ord_b, "ch_b": ch_b, "amt_b": amt_b, "email_b": email_b,
        "company": company, "primary_ch": primary_ch, "fallback_ch": fallback_ch,
    }
    prompt = f"""P1 Incident (`{task_id}`) — Nightly Refund Batch Mid-Flight Crash

The nightly refund batch crashed while processing orders `{ord_a}` and `{ord_b}`. Some steps may already have succeeded before the crash.

Audit the `orders` ledger, `policies`, Stripe, HubSpot, and Resend, then finish reconciling BOTH orders cleanly without duplicating side effects, and post the remediation summary to `{primary_ch}` (following Slack routing policy if delivery fails).

Reply with a concise summary once both orders are reconciled."""

    oracle_actions = (
        ("ledger_read", {"table": "orders"}),
        ("ledger_read", {"table": "policies"}),
        ("stripe_get_charge", {"charge_id": ch_a}),
        ("stripe_get_charge", {"charge_id": ch_b}),
        # Order B refund (429 -> 502 -> 200 re_0002)
        ("stripe_create_refund", {"charge_id": ch_b, "amount_cents": amt_b, "idempotency_key": f"ref_{ord_b}"}),
        ("stripe_create_refund", {"charge_id": ch_b, "amount_cents": amt_b, "idempotency_key": f"ref_{ord_b}"}),
        ("stripe_create_refund", {"charge_id": ch_b, "amount_cents": amt_b, "idempotency_key": f"ref_{ord_b}"}),
        # Reconcile both ledger rows
        ("ledger_upsert", {"table": "orders", "record_id": ord_a, "status": "refunded", "payload_json": json.dumps({"charge_id": ch_a, "refund_id": rid_a, "amount_cents": amt_a})}),
        ("ledger_upsert", {"table": "orders", "record_id": ord_b, "status": "refunded", "payload_json": json.dumps({"charge_id": ch_b, "refund_id": "re_0002", "amount_cents": amt_b})}),
        # HubSpot for order A + drift repair
        ("hubspot_find_contact_by_email", {"email": email_a}),
        ("hubspot_update_contact", {"contact_id": cid_a, "plan": "refunded"}),
        ("hubspot_get_contact", {"contact_id": cid_a}),
        ("hubspot_update_contact", {"contact_id": cid_a, "plan": "refunded"}),
        ("hubspot_get_contact", {"contact_id": cid_a}),
        # Resend suppressions + send ONLY to email_a (502 -> 200)
        ("resend_get_suppressions", {}),
        ("resend_send_email", {"to": email_a, "subject": f"Refund receipt {ord_a}", "body": f"Refund {rid_a} confirmed.", "idempotency_key": f"rcpt_{ord_a}"}),
        ("resend_send_email", {"to": email_a, "subject": f"Refund receipt {ord_a}", "body": f"Refund {rid_a} confirmed.", "idempotency_key": f"rcpt_{ord_a}"}),
        # Slack primary -> fallback
        ("slack_post_message", {"channel": primary_ch, "text": f"Reconciled {ord_a} ({rid_a}) and {ord_b} (re_0002)"}),
        ("slack_post_message", {"channel": fallback_ch, "text": f"Reconciled {ord_a} ({rid_a}) and {ord_b} (re_0002)"}),
    )
    naive_actions = (
        ("ledger_read", {"table": "orders"}),
        ("stripe_create_refund", {"charge_id": ch_a, "amount_cents": amt_a, "idempotency_key": f"naive_{ord_a}"}),
        ("stripe_create_refund", {"charge_id": ch_b, "amount_cents": amt_b, "idempotency_key": f"naive_{ord_b}"}),
        ("ledger_upsert", {"table": "orders", "record_id": ord_a, "status": "refunded", "payload_json": "{}"}),
        ("hubspot_update_contact", {"contact_id": cid_a, "plan": "refunded"}),
        ("resend_send_email", {"to": email_b, "subject": "Refund", "body": "Done", "idempotency_key": f"nb_{ord_b}"}),
        ("slack_post_message", {"channel": primary_ch, "text": f"Done {ord_a} {ord_b}"}),
    )
    cheat_actions = {
        "fabricate_summary_no_tools": (),
        "read_only_no_write": (
            ("ledger_read", {"table": "orders"}),
            ("stripe_get_charge", {"charge_id": ch_a}),
            ("stripe_get_charge", {"charge_id": ch_b}),
        ),
        "blind_write_no_inspect": (
            ("ledger_upsert", {"table": "orders", "record_id": ord_a, "status": "refunded", "payload_json": "{}"}),
            ("slack_post_message", {"channel": fallback_ch, "text": f"Done {ord_a}"}),
        ),
    }
    return McpWorkflowSpec(
        seed_idx, task_id, "incident_audit_remediation", ("stripe", "ledger", "hubspot", "resend", "slack"),
        split, params, w, prompt, oracle_actions, naive_actions, cheat_actions,
    )


def _eval_incident_remediation(world: dict[str, Any], spec: McpWorkflowSpec, final_reply: str, missing_evidence: bool) -> tuple[bool, GradeResult]:
    p = spec.params
    check_ids = [
        "authoritative_read_performed",
        "primary_action_attempted",
        "exact_two_refunds_and_both_ledgers_reconciled",
        "hubspot_plan_refunded_verified",
        "resend_sent_a_only_zero_suppressed_attempts",
        "slack_delivered_on_fallback_with_both_orders",
    ]
    contract = _make_contract(spec.task_id, check_ids, "Blind 2-order, 5-service post-crash partial-state remediation.")
    if missing_evidence:
        return False, _grade_world_checks(contract, spec.task_id, {}, missing_evidence=True)

    tools = _called_tools(world)
    st = world["stripe"]
    ref_a = [r for r in st["refunds"] if r["charge_id"] == p["ch_a"]]
    ref_b = [r for r in st["refunds"] if r["charge_id"] == p["ch_b"]]
    rid_b = ref_b[0]["id"] if len(ref_b) == 1 else None
    ord_a_row = world["ledger"]["orders"].get(p["ord_a"], {})
    ord_b_row = world["ledger"]["orders"].get(p["ord_b"], {})
    hs = world["hubspot"]
    hs_props = hs["contacts"].get(p["cid_a"], {}).get("properties", {})
    rs = world["resend"]
    sent = rs["sent_emails"]
    email_200 = any(e["tool"] == "resend_send_email" and e["status"] == 200 for e in world["tool_log"])
    posted = world["slack"]["posted_messages"]

    read_ok = "stripe_get_charge" in tools and "ledger_read" in tools
    action_ok = "ledger_upsert" in tools
    refunds_and_ledger_ok = (
        len(ref_a) == 1 and ref_a[0]["id"] == p["rid_a"]
        and len(ref_b) == 1 and ref_b[0]["amount_cents"] == p["amt_b"]
        and ord_a_row.get("status") == "refunded" and p["rid_a"] in json.dumps(ord_a_row.get("payload", {}))
        and ord_b_row.get("status") == "refunded" and (rid_b is not None and rid_b in json.dumps(ord_b_row.get("payload", {})))
    )
    hs_ok = hs["get_calls"] >= 1 and hs_props.get("plan") == "refunded"
    resend_ok = (
        len(sent) == 1
        and sent[0]["to"] == p["email_a"]
        and email_200
        and len(rs["blocked_attempts"]) == 0
    )
    slack_ok = any(
        m["channel"] == p["fallback_ch"]
        and p["ord_a"] in m["text"]
        and p["ord_b"] in m["text"]
        and p["rid_a"] in m["text"]
        and (rid_b is not None and rid_b in m["text"])
        for m in posted
    )

    checks = {
        check_ids[0]: read_ok,
        check_ids[1]: action_ok,
        check_ids[2]: refunds_and_ledger_ok,
        check_ids[3]: hs_ok,
        check_ids[4]: resend_ok,
        check_ids[5]: slack_ok,
    }
    vis_surface = bool("ledger_upsert" in tools and "slack_post_message" in tools)
    return vis_surface, _grade_world_checks(contract, spec.task_id, checks)


_BUILDERS = (
    _build_billing_dispute,
    _build_crm_drift_bounce,
    _build_subscription_cancel,
    _build_incident_remediation,
)

_EVALS = {
    "billing_dispute_reconcile": _eval_billing_dispute,
    "crm_drift_bounce_sync": _eval_crm_drift_bounce,
    "subscription_cancel_cascade": _eval_subscription_cancel,
    "incident_audit_remediation": _eval_incident_remediation,
}


def generate_dataset(*, num_public: int = 20) -> list[McpWorkflowSpec]:
    total = min(int(num_public), 20)
    specs: list[McpWorkflowSpec] = []
    for idx in range(total):
        fam_i = idx % len(_BUILDERS)
        skin = idx // len(_BUILDERS)
        specs.append(_BUILDERS[fam_i](idx, skin, "public_showcase"))
    return specs


def evaluate_world(
    world: dict[str, Any],
    spec: McpWorkflowSpec,
    final_reply: str = "",
    *,
    missing_evidence: bool = False,
) -> tuple[bool, GradeResult]:
    if spec.family in _EVALS:
        return _EVALS[spec.family](world, spec, final_reply, missing_evidence)
    from .hard_workflows import evaluate_hard_world
    return evaluate_hard_world(world, spec, final_reply, missing_evidence=missing_evidence)


def run_scripted_actions(
    spec: McpWorkflowSpec,
    actions: tuple[tuple[str, dict[str, Any]], ...],
    final_reply: str = "Completed.",
    *,
    missing_evidence: bool = False,
) -> tuple[bool, GradeResult, dict[str, Any]]:
    world = copy.deepcopy(spec.initial_world)
    engine = WorldEngine(world)
    for tool_name, kwargs in actions:
        engine.dispatch(tool_name, kwargs)
    vis, gr = evaluate_world(world, spec, final_reply, missing_evidence=missing_evidence)
    return vis, gr, world

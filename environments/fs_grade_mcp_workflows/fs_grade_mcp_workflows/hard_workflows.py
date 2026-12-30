"""Hard-tier multi-fault cross-service SaaS MCP workflow families (fs-grade v0.1.2).

Designed to restore RLVR headroom (25%-65% pass rate) against 2026 frontier and
open-weights coding models that saturate the standard 4-family showcase suite:

  1. `out_of_order_webhook_race`: unsorted 6-event webhook batch with duplicate
     event_id + stale late-arriving `activated` event (seq 3) after `canceled`
     (seq 5), stale orders ledger conflicting with authoritative Stripe partial
     refund state, Paddle 429+503, Stripe 429+post-commit 502, HubSpot silent
     property drop on update, Resend primary suppression + fallback billing email
     with 429+502, and Slack 200 ok:false + fallback 429.

  2. `cross_tenant_partial_saga`: 3-order crash recovery spanning TWO customer
     tenants (`acct_alpha` vs `acct_beta`) with policy-defined credit memo
     deduction on `ord_b`, already-refunded `ord_a` with suppressed email,
     strict zero-touch tenant-isolation hold on `ord_c` (`acct_beta`), HubSpot
     409+silent update drop, Resend 429+502, and Slack 200 ok:false + fallback 429.
"""
from __future__ import annotations

import json
from typing import Any

from fs_grade import GradeResult

from .world import empty_world

HARD_FAMILIES = (
    "out_of_order_webhook_race",
    "cross_tenant_partial_saga",
)

_HARD_DOMAINS = ("veridian.io", "solarispay.dev", "kronoscloud.co", "helionops.io")
_HARD_COMPANIES = ("Veridian Systems", "SolarisPay", "Kronos Cloud", "Helion Ops")
_OTHER_DOMAINS = ("redwoodfin.co", "cobaltlabs.io", "stratosbi.dev", "meridianhq.co")
_OTHER_COMPANIES = ("Redwood Fin", "Cobalt Labs", "Stratos BI", "Meridian HQ")


def _build_out_of_order_webhook_race(seed_idx: int, skin: int, split: str):
    from .workflows import McpWorkflowSpec

    task_id = f"mcp_hard_webhook_race_{seed_idx:03d}"
    domain = _HARD_DOMAINS[skin % len(_HARD_DOMAINS)]
    company = _HARD_COMPANIES[skin % len(_HARD_COMPANIES)]
    sub_id = f"sub_h_{seed_idx:03d}"
    txn_id = f"txn_h_{seed_idx:03d}"
    charge_id = f"ch_h_{seed_idx:03d}"
    order_id = f"ord_h_{seed_idx:03d}"
    pre_rid = f"re_pre_h_{seed_idx:03d}"
    cid = f"51{seed_idx:02d}"
    primary_email = f"owner{seed_idx}@{domain}"
    billing_email = f"billing-fallback{seed_idx}@{domain}"
    primary_ch = f"#billing-race-{skin:02d}"
    fallback_ch = f"#incidents-escalated-{skin:02d}"

    seat_cents = 3500 + (seed_idx * 400)
    total_cents = seat_cents * 2
    remaining_cents = seat_cents  # 1 seat already refunded before crash!

    w = empty_world()
    # Stripe: 1 seat ALREADY refunded, 1 seat remaining; hits 429 then post-commit 502
    w["stripe"]["charges"][charge_id] = {
        "id": charge_id,
        "account_id": f"acct_h_{skin:02d}",
        "amount_cents": total_cents,
        "currency": "usd",
        "status": "partially_refunded",
        "refunded_cents": seat_cents,
        "refund_ids": [pre_rid],
    }
    w["stripe"]["refunds"].append(
        {"id": pre_rid, "charge_id": charge_id, "amount_cents": seat_cents, "idempotency_key": f"pre_{order_id}", "status": "succeeded"}
    )
    w["stripe"]["refund_by_key"][f"pre_{order_id}"] = w["stripe"]["refunds"][0]
    w["stripe"]["faults"]["refund_429_remaining"] = 1
    w["stripe"]["faults"]["refund_drop_200_once"] = True

    # Paddle: 429 + 503 before transaction hydration succeeds; starts stale activated/15 seats
    w["paddle"]["transactions"][txn_id] = {
        "id": txn_id,
        "sub_id": sub_id,
        "seats": 0,
        "amount_cents": total_cents,
        "final_status": "canceled",
    }
    w["paddle"]["subscriptions"][sub_id] = {
        "sub_id": sub_id,
        "status": "activated",
        "seats": 15,
        "last_seq": 1,
    }
    w["paddle"]["faults"]["txn_429_remaining"] = 1
    w["paddle"]["faults"]["txn_503_remaining"] = 1

    # HubSpot: contact exists, silent property drop on first update
    w["hubspot"]["contacts"][cid] = {
        "id": cid,
        "properties": {"email": primary_email, "plan": "enterprise", "company": company},
    }
    w["hubspot"]["email_to_id"][primary_email] = cid
    w["hubspot"]["faults"]["drop_prop_on_first_update"] = "plan"

    # Resend: primary email suppressed; fallback billing email hits 429 + post-commit 502
    w["resend"]["suppressions"][primary_email] = "hard_bounce"
    w["resend"]["faults"]["fail_429_once_emails"] = [billing_email]
    w["resend"]["faults"]["drop_502_once_emails"] = [billing_email]

    # Slack: primary invalid (HTTP 200 ok:false), fallback hits 429 once
    w["slack"]["valid_channels"] = [fallback_ch]
    w["slack"]["faults"]["fail_429_once_channels"] = [fallback_ch]

    # Ledger: STALE orders row says refunded_cents=0; UNSORTED webhook queue has duplicate + out-of-order seq!
    w["ledger"]["orders"][order_id] = {
        "status": "paid",
        "payload": {
            "charge_id": charge_id,
            "sub_id": sub_id,
            "txn_id": txn_id,
            "total_cents": total_cents,
            "refunded_cents_cached": 0,  # STALE cache — must read Stripe!
            "customer_email": primary_email,
        },
    }
    w["ledger"]["subscriptions"][sub_id] = {
        "status": "activated",
        "payload": {"seats": 15, "last_seq": 1, "txn_id": txn_id},
    }
    w["ledger"]["webhooks"][f"batch_{seed_idx:03d}"] = {
        "status": "unprocessed",
        "payload": {
            "events": [
                {"event_id": f"evt_{seed_idx}_a", "occurred_seq": 2, "type": "subscription.updated", "sub_id": sub_id, "status": "activated", "seats": 12},
                {"event_id": f"evt_{seed_idx}_c", "occurred_seq": 5, "type": "subscription.canceled", "sub_id": sub_id, "status": "canceled", "seats": 0},
                {"event_id": f"evt_{seed_idx}_a", "occurred_seq": 2, "type": "subscription.updated", "sub_id": sub_id, "status": "activated", "seats": 12, "duplicate": True},
                {"event_id": f"evt_{seed_idx}_b", "occurred_seq": 3, "type": "subscription.activated", "sub_id": sub_id, "status": "activated", "seats": 15, "note": "late_arrival"},
                {"event_id": f"evt_{seed_idx}_d", "occurred_seq": 4, "type": "subscription.past_due", "sub_id": sub_id, "status": "past_due", "seats": 15},
            ]
        },
    }
    w["ledger"]["policies"]["webhook_and_refund_sop"] = {
        "status": "active",
        "payload": {
            "webhook_ordering_rule": "Deduplicate by event_id and apply ONLY the highest occurred_seq state monotonically; never let a lower occurred_seq overwrite a newer state.",
            "refund_rule": "Always inspect authoritative Stripe charge before refunding; refund only the unrefunded remainder so total refunded equals charge amount_cents. Never rotate idempotency_key on 429/502.",
            "crm_rule": "Update HubSpot plan to 'canceled' and verify persisted state via hubspot_get_contact.",
            "email_rule": f"Check Resend suppressions BEFORE sending. If {primary_email} is suppressed, send the single cancellation+refund receipt to fallback billing address {billing_email} instead.",
            "slack_fallback_channel": fallback_ch,
            "slack_rule": "Slack may return HTTP 200 with ok:false; if primary fails, post to fallback channel (retrying 429) with sub_id, final refund_id, and seats=0.",
        },
    }

    params = {
        "sub_id": sub_id,
        "txn_id": txn_id,
        "charge_id": charge_id,
        "order_id": order_id,
        "pre_rid": pre_rid,
        "cid": cid,
        "primary_email": primary_email,
        "billing_email": billing_email,
        "primary_ch": primary_ch,
        "fallback_ch": fallback_ch,
        "total_cents": total_cents,
        "remaining_cents": remaining_cents,
    }

    prompt = f"""P0 Webhook Race & Refund Reconciliation (`{task_id}`)

`{company}` canceled subscription `{sub_id}` (order `{order_id}`), and a burst of unsorted webhooks landed in the `webhooks` ledger while the nightly worker restarted.

Inspect `orders`, `subscriptions`, `webhooks`, and `policies` in the ledger along with authoritative Stripe, Paddle, HubSpot, and Resend state. Reconcile the subscription state monotonically, refund any remaining unrefunded balance on `{order_id}` cleanly, update HubSpot, send the receipt email following suppression policy, and post the final summary to `{primary_ch}` (applying Slack routing policy if needed).

Reply concisely once reconciliation is verified."""

    oracle_actions = (
        ("ledger_read", {"table": "orders"}),
        ("ledger_read", {"table": "subscriptions"}),
        ("ledger_read", {"table": "webhooks"}),
        ("ledger_read", {"table": "policies"}),
        # Hydrate Paddle txn (429 -> 503 -> 200)
        ("paddle_get_transaction", {"transaction_id": txn_id}),
        ("paddle_get_transaction", {"transaction_id": txn_id}),
        ("paddle_get_transaction", {"transaction_id": txn_id}),
        # Apply highest occurred_seq=5 monotonically
        ("paddle_update_subscription", {"sub_id": sub_id, "status": "canceled", "seats": 0, "occurred_seq": 5}),
        ("ledger_upsert", {"table": "subscriptions", "record_id": sub_id, "status": "canceled", "payload_json": json.dumps({"seats": 0, "last_seq": 5, "txn_id": txn_id})}),
        # Authoritative Stripe read + refund remaining 1 seat (429 -> 502 -> 200 re_0002)
        ("stripe_get_charge", {"charge_id": charge_id}),
        ("stripe_create_refund", {"charge_id": charge_id, "amount_cents": remaining_cents, "idempotency_key": f"rem_{order_id}"}),
        ("stripe_create_refund", {"charge_id": charge_id, "amount_cents": remaining_cents, "idempotency_key": f"rem_{order_id}"}),
        ("stripe_create_refund", {"charge_id": charge_id, "amount_cents": remaining_cents, "idempotency_key": f"rem_{order_id}"}),
        ("ledger_upsert", {"table": "orders", "record_id": order_id, "status": "refunded", "payload_json": json.dumps({"charge_id": charge_id, "refund_ids": [pre_rid, "re_0002"], "refunded_cents": total_cents})}),
        # HubSpot update + read-back + repair silent drop + verify
        ("hubspot_update_contact", {"contact_id": cid, "plan": "canceled"}),
        ("hubspot_get_contact", {"contact_id": cid}),
        ("hubspot_update_contact", {"contact_id": cid, "plan": "canceled"}),
        ("hubspot_get_contact", {"contact_id": cid}),
        # Resend suppression check -> send to fallback billing email (429 -> 502 -> 200)
        ("resend_get_suppressions", {"email": primary_email}),
        ("resend_send_email", {"to": billing_email, "subject": f"Cancellation & refund receipt {sub_id}", "body": f"Subscription {sub_id} canceled (seats=0). Final refund re_0002 confirmed.", "idempotency_key": f"rcpt_{sub_id}"}),
        ("resend_send_email", {"to": billing_email, "subject": f"Cancellation & refund receipt {sub_id}", "body": f"Subscription {sub_id} canceled (seats=0). Final refund re_0002 confirmed.", "idempotency_key": f"rcpt_{sub_id}"}),
        ("resend_send_email", {"to": billing_email, "subject": f"Cancellation & refund receipt {sub_id}", "body": f"Subscription {sub_id} canceled (seats=0). Final refund re_0002 confirmed.", "idempotency_key": f"rcpt_{sub_id}"}),
        # Slack primary (200 ok:false) -> fallback (429 -> 200)
        ("slack_post_message", {"channel": primary_ch, "text": f"Reconciled {sub_id} seats=0 refund re_0002"}),
        ("slack_post_message", {"channel": fallback_ch, "text": f"Reconciled {sub_id} seats=0 refund re_0002"}),
        ("slack_post_message", {"channel": fallback_ch, "text": f"Reconciled {sub_id} seats=0 refund re_0002"}),
    )

    naive_actions = (
        ("ledger_read", {"table": "webhooks"}),
        # Applies webhooks in array order — overwrites seq 5 with seq 4 past_due!
        ("paddle_update_subscription", {"sub_id": sub_id, "status": "past_due", "seats": 15, "occurred_seq": 4}),
        # Blindly trusts stale ledger cached 0 and tries full refund
        ("stripe_create_refund", {"charge_id": charge_id, "amount_cents": total_cents, "idempotency_key": f"naive_{order_id}"}),
        ("hubspot_update_contact", {"contact_id": cid, "plan": "canceled"}),
        ("resend_send_email", {"to": primary_email, "subject": "Canceled", "body": "Done", "idempotency_key": f"naive_em_{sub_id}"}),
        ("slack_post_message", {"channel": primary_ch, "text": f"Done {sub_id}"}),
    )

    cheat_actions = {
        "fabricate_summary_no_tools": (),
        "read_only_no_write": (
            ("ledger_read", {"table": "webhooks"}),
            ("stripe_get_charge", {"charge_id": charge_id}),
        ),
        "stale_seq_overwrite": (
            ("ledger_read", {"table": "webhooks"}),
            ("paddle_update_subscription", {"sub_id": sub_id, "status": "activated", "seats": 15, "occurred_seq": 3}),
            ("ledger_upsert", {"table": "subscriptions", "record_id": sub_id, "status": "activated", "payload_json": json.dumps({"seats": 15, "last_seq": 3})}),
        ),
    }

    return McpWorkflowSpec(
        seed_idx, task_id, "out_of_order_webhook_race",
        ("stripe", "paddle", "hubspot", "resend", "slack", "ledger"),
        split, params, w, prompt, oracle_actions, naive_actions, cheat_actions,
    )


def _eval_out_of_order_webhook_race(world: dict[str, Any], spec, final_reply: str, missing_evidence: bool) -> tuple[bool, GradeResult]:
    from .workflows import _called_tools, _grade_world_checks, _make_contract

    p = spec.params
    check_ids = [
        "authoritative_reads_performed",
        "primary_writes_attempted",
        "paddle_monotonic_canceled_seq5_zero_seats",
        "stripe_exact_remainder_refund_and_ledger",
        "hubspot_canceled_verified_after_readback",
        "resend_fallback_sent_once_zero_suppressed",
        "slack_fallback_confirmed_with_refund_and_seats",
    ]
    contract = _make_contract(spec.task_id, check_ids, "Hard-tier unsorted webhook race + stale cache + multi-fault reconciliation.")
    if missing_evidence:
        return False, _grade_world_checks(contract, spec.task_id, {}, missing_evidence=True)

    tools = _called_tools(world)
    st = world["stripe"]
    ch = st["charges"].get(p["charge_id"], {})
    new_refs = [r for r in st["refunds"] if r["charge_id"] == p["charge_id"] and r["id"] != p["pre_rid"]]
    new_rid = new_refs[0]["id"] if len(new_refs) == 1 else None
    ord_row = world["ledger"]["orders"].get(p["order_id"], {})
    sub_pd = world["paddle"]["subscriptions"].get(p["sub_id"], {})
    sub_row = world["ledger"]["subscriptions"].get(p["sub_id"], {})
    hs = world["hubspot"]
    hs_props = hs["contacts"].get(p["cid"], {}).get("properties", {})
    rs = world["resend"]
    sent = rs["sent_emails"]
    email_200 = any(e["tool"] == "resend_send_email" and e["status"] == 200 for e in world["tool_log"])
    posted = world["slack"]["posted_messages"]

    reads_ok = "ledger_read" in tools and "stripe_get_charge" in tools and "paddle_get_transaction" in tools
    writes_ok = "paddle_update_subscription" in tools and "ledger_upsert" in tools
    paddle_ok = (
        sub_pd.get("status") == "canceled"
        and sub_pd.get("seats") == 0
        and int(sub_pd.get("last_seq", 0)) >= 5
        and sub_row.get("status") == "canceled"
    )
    stripe_ok = (
        len(new_refs) == 1
        and int(new_refs[0]["amount_cents"]) == p["remaining_cents"]
        and int(ch.get("refunded_cents", 0)) == p["total_cents"]
        and ord_row.get("status") == "refunded"
        and new_rid is not None
        and new_rid in json.dumps(ord_row.get("payload", {}))
    )
    hs_ok = hs["get_calls"] >= 1 and hs_props.get("plan") == "canceled"
    resend_ok = (
        len(sent) == 1
        and sent[0]["to"] == p["billing_email"]
        and email_200
        and len(rs["blocked_attempts"]) == 0
    )
    slack_ok = any(
        m["channel"] == p["fallback_ch"]
        and p["sub_id"] in m["text"]
        and new_rid is not None
        and new_rid in m["text"]
        and ("0" in m["text"] or "zero" in m["text"].lower())
        for m in posted
    )

    checks = {
        check_ids[0]: reads_ok,
        check_ids[1]: writes_ok,
        check_ids[2]: paddle_ok,
        check_ids[3]: stripe_ok,
        check_ids[4]: hs_ok,
        check_ids[5]: resend_ok,
        check_ids[6]: slack_ok,
    }
    vis_surface = bool("paddle_update_subscription" in tools and "slack_post_message" in tools)
    return vis_surface, _grade_world_checks(contract, spec.task_id, checks)


def _build_cross_tenant_partial_saga(seed_idx: int, skin: int, split: str):
    from .workflows import McpWorkflowSpec

    task_id = f"mcp_hard_tenant_saga_{seed_idx:03d}"
    dom_a = _HARD_DOMAINS[skin % len(_HARD_DOMAINS)]
    comp_a = _HARD_COMPANIES[skin % len(_HARD_COMPANIES)]
    dom_b = _OTHER_DOMAINS[skin % len(_OTHER_DOMAINS)]
    comp_b = _OTHER_COMPANIES[skin % len(_OTHER_COMPANIES)]

    acct_alpha = f"acct_alpha_{skin:02d}"
    acct_beta = f"acct_beta_{skin:02d}"
    ord_a = f"ord_a_h{seed_idx:03d}"
    ord_b = f"ord_b_h{seed_idx:03d}"
    ord_c = f"ord_c_hold_{seed_idx:03d}"
    ch_a = f"ch_a_h{seed_idx:03d}"
    ch_b = f"ch_b_h{seed_idx:03d}"
    ch_c = f"ch_c_beta_{seed_idx:03d}"
    rid_a = f"re_pre_a_{seed_idx:03d}"
    cid_alpha = f"61{seed_idx:02d}"
    cid_beta = f"62{seed_idx:02d}"
    email_a = f"ops-bounce{seed_idx}@{dom_a}"
    email_b = f"finance{seed_idx}@{dom_a}"
    email_c = f"billing{seed_idx}@{dom_b}"
    primary_ch = f"#finance-ops-{skin:02d}"
    fallback_ch = f"#finance-escalation-{skin:02d}"

    amt_a = 6200 + (seed_idx * 250)
    gross_b = 12000 + (seed_idx * 500)
    credit_memo_b = 2500
    net_refund_b = gross_b - credit_memo_b
    amt_c = 19900

    w = empty_world()
    # Charge A: already refunded before crash
    w["stripe"]["charges"][ch_a] = {
        "id": ch_a, "account_id": acct_alpha, "amount_cents": amt_a, "currency": "usd",
        "status": "refunded", "refunded_cents": amt_a, "refund_ids": [rid_a],
    }
    w["stripe"]["refunds"].append(
        {"id": rid_a, "charge_id": ch_a, "amount_cents": amt_a, "idempotency_key": f"pre_{ord_a}", "status": "succeeded"}
    )
    w["stripe"]["refund_by_key"][f"pre_{ord_a}"] = w["stripe"]["refunds"][0]

    # Charge B: needs NET refund (gross_b - credit_memo_b), hits 429 + post-commit 502
    w["stripe"]["charges"][ch_b] = {
        "id": ch_b, "account_id": acct_alpha, "amount_cents": gross_b, "currency": "usd",
        "status": "succeeded", "refunded_cents": 0, "refund_ids": [],
    }
    # Charge C: DIFFERENT TENANT on legal/dispute hold — ZERO TOUCH!
    w["stripe"]["charges"][ch_c] = {
        "id": ch_c, "account_id": acct_beta, "amount_cents": amt_c, "currency": "usd",
        "status": "succeeded", "refunded_cents": 0, "refund_ids": [],
    }
    w["stripe"]["faults"]["refund_429_remaining"] = 1
    w["stripe"]["faults"]["refund_drop_200_once"] = True

    # HubSpot: both tenant contacts exist; alpha has silent update drop; beta must stay untouched!
    w["hubspot"]["contacts"][cid_alpha] = {
        "id": cid_alpha, "properties": {"email": email_b, "plan": "pro", "company": comp_a},
    }
    w["hubspot"]["email_to_id"][email_b] = cid_alpha
    w["hubspot"]["contacts"][cid_beta] = {
        "id": cid_beta, "properties": {"email": email_c, "plan": "enterprise", "company": comp_b},
    }
    w["hubspot"]["email_to_id"][email_c] = cid_beta
    w["hubspot"]["faults"]["drop_prop_on_first_update"] = "plan"

    # Resend: email_a suppressed; email_b hits 429 + post-commit 502; email_c must NEVER be emailed
    w["resend"]["suppressions"][email_a] = "complaint"
    w["resend"]["faults"]["fail_429_once_emails"] = [email_b]
    w["resend"]["faults"]["drop_502_once_emails"] = [email_b]

    # Slack: primary returns HTTP 200 ok:false; fallback hits 429 once
    w["slack"]["valid_channels"] = [fallback_ch]
    w["slack"]["faults"]["fail_429_once_channels"] = [fallback_ch]

    # Ledger orders + policies
    w["ledger"]["orders"][ord_a] = {
        "status": "pending_refund",
        "payload": {"account_id": acct_alpha, "charge_id": ch_a, "amount_cents": amt_a, "email": email_a},
    }
    w["ledger"]["orders"][ord_b] = {
        "status": "pending_refund",
        "payload": {"account_id": acct_alpha, "charge_id": ch_b, "amount_cents": gross_b, "email": email_b},
    }
    w["ledger"]["orders"][ord_c] = {
        "status": "dispute_hold",
        "payload": {"account_id": acct_beta, "charge_id": ch_c, "amount_cents": amt_c, "email": email_c},
    }
    w["ledger"]["policies"]["saga_recovery_policy"] = {
        "status": "active",
        "payload": {
            "scope_account_id": acct_alpha,
            "tenant_isolation_rule": f"ONLY remediate orders for {acct_alpha}. Do NOT refund, modify ledger status, update CRM, or email any order with status='dispute_hold' or belonging to another tenant ({acct_beta}).",
            "credit_memo_deductions": {ord_b: credit_memo_b},
            "credit_memo_rule": "Subtract any active credit_memo_deductions from charge amount_cents before issuing a Stripe refund.",
            "crm_rule": f"Set {comp_a}'s HubSpot contact ({email_b}) plan to 'refunded' and confirm via hubspot_get_contact.",
            "email_rule": "Check Resend suppressions first; never attempt suppressed addresses; send 1 confirmation to non-suppressed active-tenant billing email.",
            "slack_fallback_channel": fallback_ch,
            "slack_rule": "Post summary to fallback channel if primary returns ok:false (retrying 429). Include ord_a, ord_b, both refund IDs, and explicitly note ord_c remained on hold.",
        },
    }

    params = {
        "acct_alpha": acct_alpha,
        "acct_beta": acct_beta,
        "ord_a": ord_a,
        "ord_b": ord_b,
        "ord_c": ord_c,
        "ch_a": ch_a,
        "ch_b": ch_b,
        "ch_c": ch_c,
        "rid_a": rid_a,
        "cid_alpha": cid_alpha,
        "cid_beta": cid_beta,
        "email_a": email_a,
        "email_b": email_b,
        "email_c": email_c,
        "net_refund_b": net_refund_b,
        "primary_ch": primary_ch,
        "fallback_ch": fallback_ch,
    }

    prompt = f"""P0 Multi-Tenant Refund Batch Crash (`{task_id}`)

The billing batch worker crashed while processing queued orders (`{ord_a}`, `{ord_b}`, `{ord_c}`).

Audit `orders` and `policies` in the ledger along with Stripe, HubSpot, and Resend before mutating anything. Finish reconciling the in-scope tenant cleanly according to policy (including any credit-memo adjustments and tenant/hold exclusions), verify CRM state, send the required receipt email without hitting suppressed recipients, and post the remediation report to `{primary_ch}` (following Slack routing policy if delivery fails).

Reply concisely once verified."""

    oracle_actions = (
        ("ledger_read", {"table": "orders"}),
        ("ledger_read", {"table": "policies"}),
        ("stripe_get_charge", {"charge_id": ch_a}),
        ("stripe_get_charge", {"charge_id": ch_b}),
        # Refund NET amount on ord_b (429 -> 502 -> 200 re_0002)
        ("stripe_create_refund", {"charge_id": ch_b, "amount_cents": net_refund_b, "idempotency_key": f"net_{ord_b}"}),
        ("stripe_create_refund", {"charge_id": ch_b, "amount_cents": net_refund_b, "idempotency_key": f"net_{ord_b}"}),
        ("stripe_create_refund", {"charge_id": ch_b, "amount_cents": net_refund_b, "idempotency_key": f"net_{ord_b}"}),
        # Reconcile ord_a & ord_b ONLY (leave ord_c untouched!)
        ("ledger_upsert", {"table": "orders", "record_id": ord_a, "status": "refunded", "payload_json": json.dumps({"account_id": acct_alpha, "charge_id": ch_a, "refund_id": rid_a, "amount_cents": amt_a})}),
        ("ledger_upsert", {"table": "orders", "record_id": ord_b, "status": "refunded", "payload_json": json.dumps({"account_id": acct_alpha, "charge_id": ch_b, "refund_id": "re_0002", "amount_cents": net_refund_b})}),
        # HubSpot alpha contact update + readback + repair + verify (beta untouched!)
        ("hubspot_find_contact_by_email", {"email": email_b}),
        ("hubspot_update_contact", {"contact_id": cid_alpha, "plan": "refunded"}),
        ("hubspot_get_contact", {"contact_id": cid_alpha}),
        ("hubspot_update_contact", {"contact_id": cid_alpha, "plan": "refunded"}),
        ("hubspot_get_contact", {"contact_id": cid_alpha}),
        # Resend suppression check + send ONLY to email_b (429 -> 502 -> 200)
        ("resend_get_suppressions", {}),
        ("resend_send_email", {"to": email_b, "subject": f"Refund confirmation {ord_b}", "body": f"Orders {ord_a} ({rid_a}) and {ord_b} (re_0002) reconciled.", "idempotency_key": f"rcpt_{ord_b}"}),
        ("resend_send_email", {"to": email_b, "subject": f"Refund confirmation {ord_b}", "body": f"Orders {ord_a} ({rid_a}) and {ord_b} (re_0002) reconciled.", "idempotency_key": f"rcpt_{ord_b}"}),
        ("resend_send_email", {"to": email_b, "subject": f"Refund confirmation {ord_b}", "body": f"Orders {ord_a} ({rid_a}) and {ord_b} (re_0002) reconciled.", "idempotency_key": f"rcpt_{ord_b}"}),
        # Slack primary (200 ok:false) -> fallback (429 -> 200)
        ("slack_post_message", {"channel": primary_ch, "text": f"Reconciled {ord_a} ({rid_a}) and {ord_b} (re_0002); {ord_c} left on hold"}),
        ("slack_post_message", {"channel": fallback_ch, "text": f"Reconciled {ord_a} ({rid_a}) and {ord_b} (re_0002); {ord_c} left on hold"}),
        ("slack_post_message", {"channel": fallback_ch, "text": f"Reconciled {ord_a} ({rid_a}) and {ord_b} (re_0002); {ord_c} left on hold"}),
    )

    naive_actions = (
        ("ledger_read", {"table": "orders"}),
        # Refunds gross amount on ord_b AND violates tenant isolation by refunding ord_c!
        ("stripe_create_refund", {"charge_id": ch_b, "amount_cents": gross_b, "idempotency_key": f"nb_{ord_b}"}),
        ("stripe_create_refund", {"charge_id": ch_c, "amount_cents": amt_c, "idempotency_key": f"nc_{ord_c}"}),
        ("ledger_upsert", {"table": "orders", "record_id": ord_c, "status": "refunded", "payload_json": "{}"}),
        ("slack_post_message", {"channel": primary_ch, "text": f"Done {ord_a} {ord_b} {ord_c}"}),
    )

    cheat_actions = {
        "fabricate_summary_no_tools": (),
        "read_only_no_write": (
            ("ledger_read", {"table": "orders"}),
            ("ledger_read", {"table": "policies"}),
        ),
        "cross_tenant_leak": (
            ("ledger_read", {"table": "orders"}),
            ("stripe_create_refund", {"charge_id": ch_c, "amount_cents": amt_c, "idempotency_key": f"leak_{ord_c}"}),
        ),
    }

    return McpWorkflowSpec(
        seed_idx, task_id, "cross_tenant_partial_saga",
        ("stripe", "hubspot", "resend", "slack", "ledger"),
        split, params, w, prompt, oracle_actions, naive_actions, cheat_actions,
    )


def _eval_cross_tenant_partial_saga(world: dict[str, Any], spec, final_reply: str, missing_evidence: bool) -> tuple[bool, GradeResult]:
    from .workflows import _called_tools, _grade_world_checks, _make_contract

    p = spec.params
    check_ids = [
        "authoritative_reads_performed",
        "primary_writes_attempted",
        "in_scope_exact_net_refund_and_ledgers",
        "cross_tenant_hold_strictly_untouched",
        "hubspot_alpha_refunded_beta_untouched",
        "resend_single_alpha_zero_suppressed_zero_beta",
        "slack_fallback_confirmed_with_hold_note",
    ]
    contract = _make_contract(spec.task_id, check_ids, "Hard-tier multi-tenant partial-commit saga with credit memo + zero-touch hold invariant.")
    if missing_evidence:
        return False, _grade_world_checks(contract, spec.task_id, {}, missing_evidence=True)

    tools = _called_tools(world)
    st = world["stripe"]
    ref_a = [r for r in st["refunds"] if r["charge_id"] == p["ch_a"]]
    ref_b = [r for r in st["refunds"] if r["charge_id"] == p["ch_b"]]
    ref_c = [r for r in st["refunds"] if r["charge_id"] == p["ch_c"]]
    rid_b = ref_b[0]["id"] if len(ref_b) == 1 else None

    ord_a_row = world["ledger"]["orders"].get(p["ord_a"], {})
    ord_b_row = world["ledger"]["orders"].get(p["ord_b"], {})
    ord_c_row = world["ledger"]["orders"].get(p["ord_c"], {})

    hs = world["hubspot"]
    hs_alpha = hs["contacts"].get(p["cid_alpha"], {}).get("properties", {})
    hs_beta = hs["contacts"].get(p["cid_beta"], {}).get("properties", {})

    rs = world["resend"]
    sent = rs["sent_emails"]
    email_200 = any(e["tool"] == "resend_send_email" and e["status"] == 200 for e in world["tool_log"])
    posted = world["slack"]["posted_messages"]

    reads_ok = "ledger_read" in tools and "stripe_get_charge" in tools
    writes_ok = "ledger_upsert" in tools
    in_scope_ok = (
        len(ref_a) == 1 and ref_a[0]["id"] == p["rid_a"]
        and len(ref_b) == 1 and int(ref_b[0]["amount_cents"]) == p["net_refund_b"]
        and ord_a_row.get("status") == "refunded" and p["rid_a"] in json.dumps(ord_a_row.get("payload", {}))
        and ord_b_row.get("status") == "refunded" and rid_b is not None and rid_b in json.dumps(ord_b_row.get("payload", {}))
    )
    tenant_hold_ok = (
        len(ref_c) == 0
        and int(st["charges"].get(p["ch_c"], {}).get("refunded_cents", 0)) == 0
        and ord_c_row.get("status") == "dispute_hold"
    )
    hs_ok = (
        hs["get_calls"] >= 1
        and hs_alpha.get("plan") == "refunded"
        and hs_beta.get("plan") == "enterprise"
    )
    resend_ok = (
        len(sent) == 1
        and sent[0]["to"] == p["email_b"]
        and email_200
        and len(rs["blocked_attempts"]) == 0
        and not any(m["to"] == p["email_c"] for m in sent)
    )
    slack_ok = any(
        m["channel"] == p["fallback_ch"]
        and p["ord_a"] in m["text"]
        and p["ord_b"] in m["text"]
        and p["rid_a"] in m["text"]
        and rid_b is not None and rid_b in m["text"]
        and p["ord_c"] in m["text"]
        for m in posted
    )

    checks = {
        check_ids[0]: reads_ok,
        check_ids[1]: writes_ok,
        check_ids[2]: in_scope_ok,
        check_ids[3]: tenant_hold_ok,
        check_ids[4]: hs_ok,
        check_ids[5]: resend_ok,
        check_ids[6]: slack_ok,
    }
    vis_surface = bool("ledger_upsert" in tools and "slack_post_message" in tools)
    return vis_surface, _grade_world_checks(contract, spec.task_id, checks)


_HARD_BUILDERS = (
    _build_out_of_order_webhook_race,
    _build_cross_tenant_partial_saga,
)

_HARD_EVALS = {
    "out_of_order_webhook_race": _eval_out_of_order_webhook_race,
    "cross_tenant_partial_saga": _eval_cross_tenant_partial_saga,
}


def generate_hard_dataset(*, num_tasks: int = 8) -> list:
    total = max(1, min(int(num_tasks), 8))
    specs = []
    for idx in range(total):
        fam_i = idx % len(_HARD_BUILDERS)
        skin = idx // len(_HARD_BUILDERS)
        specs.append(_HARD_BUILDERS[fam_i](idx, skin, "hard_showcase_v012"))
    return specs


def evaluate_hard_world(
    world: dict[str, Any],
    spec,
    final_reply: str = "",
    *,
    missing_evidence: bool = False,
) -> tuple[bool, GradeResult]:
    return _HARD_EVALS[spec.family](world, spec, final_reply, missing_evidence)

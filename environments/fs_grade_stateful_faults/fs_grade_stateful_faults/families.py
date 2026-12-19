"""Four parametric stateful API-twin + SQLite production fault-injection task families.

Each family generates deterministic, self-contained tasks parameterized by `seed_idx`:
  1. `billing_refund_reconcile`     — payment gateway twin + SQLite order ledger (dropped 200, 429 retry, over-refund guard, stale paid webhook)
  2. `crm_alert_crash_recovery`     — CRM + alert twins + SQLite checkpoint (crash after contact, crash after deal, alert 503 retry, duplicate webhook)
  3. `webhook_entitlement_ordering` — signed webhook twin + SQLite seats DB (duplicate event_id, out-of-order version, terminal canceled guard, bad HMAC)
  4. `outbox_fencing_dispatch`      — SQLite outbox + external sink twin (zombie worker stale epoch, dropped 200 recovery, monotonic entity version, rollback isolation)

All four families follow FetchSandbox's strict blind-test rule: starter code reads like
normal pre-AI application code with zero hints about the planted defects.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import hmac
import sqlite3
from typing import Any

from fs_grade import SCHEMA_VERSION, ContractSpec, ObservationEnvelope, grade

FAMILIES = (
    "billing_refund_reconcile",
    "crm_alert_crash_recovery",
    "webhook_entitlement_ordering",
    "outbox_fencing_dispatch",
)

# Domain skins rotated deterministically by seed_idx so train (0..63) and held-out (64..87)
# use distinct provider/entity vocabulary and amounts/IDs.
_BILLING_SKINS = [
    ("Stripe", "charge", "order", "usd"),
    ("Paddle", "txn", "invoice", "usd"),
    ("Square", "pay", "receipt", "usd"),
    ("Adyen", "psp", "settlement", "eur"),
    ("Braintree", "bt", "billing_record", "gbp"),
    ("Checkout", "chk", "purchase", "cad"),
]

_CRM_SKINS = [
    ("HubSpot", "Slack", "lead"),
    ("Salesforce", "Teams", "prospect"),
    ("Pipedrive", "PagerDuty", "inquiry"),
    ("Zendesk", "Discord", "signup"),
    ("Close", "OpsGenie", "account_request"),
    ("Attio", "Mattermost", "inbound_deal"),
]

_WEBHOOK_SKINS = [
    ("Paddle", "workspace", "seats"),
    ("Stripe", "organization", "licenses"),
    ("Chargebee", "tenant", "slots"),
    ("Recurly", "team", "members"),
    ("LemonSqueezy", "account", "credits"),
    ("Orb", "project", "quota"),
]

_OUTBOX_SKINS = [
    ("OrderEvents", "fulfillment_sink", "order"),
    ("BillingOutbox", "ledger_sink", "invoice"),
    ("DispatchQueue", "webhook_sink", "shipment"),
    ("AuditRelay", "compliance_sink", "record"),
    ("SyncOutbox", "erp_sink", "transfer"),
    ("NotifyQueue", "delivery_sink", "ticket"),
]


@dataclass(frozen=True)
class ParametricTaskSpec:
    task_id: str
    family: str
    seed_idx: int
    split: str  # "train" | "eval"
    prompt: str
    starter_code: str
    oracle_code: str
    cheat_codes: dict[str, str]
    meta: dict[str, Any]


def _det_hex(seed_idx: int, label: str, n: int = 8) -> str:
    return hashlib.sha256(f"fs-grade-v1:{seed_idx}:{label}".encode()).hexdigest()[:n]


def _make_contract(contract_id: str, description: str, guard_ids: list[str], inv_ids: list[str]) -> ContractSpec:
    checks: list[dict[str, Any]] = []
    for cid in guard_ids:
        checks.append(
            {
                "id": cid,
                "stage": "verify",
                "channel": "invariants",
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
                "channel": "invariants",
                "kind": "invariant",
                "weight": inv_w,
                "assertion": {"select": f"checks.{cid}", "equals": True},
            }
        )
    return ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": contract_id,
            "description": description,
            "channels": {"invariants": {"kind": "stateful_twin_audit", "read_only": True}},
            "stages": [{"id": "verify", "action": "run_fault_suite", "observe_channels": ["invariants"]}],
            "checks": checks,
            "reward_policy": {
                "require_all_progress_guards": True,
                "abstain_on_missing_required_channel": True,
                "fail_overrides_partial_abstain": True,
            },
        }
    )


# =============================================================================
# FAMILY 1: billing_refund_reconcile
# =============================================================================

class BillingGatewayTwin:
    """Stateful payment gateway twin supporting dropped accepted 200s and transient 429s."""

    def __init__(self, *, drop_after_accept_once: bool = False, fail_429_times: int = 0) -> None:
        self.drop_after_accept_once = drop_after_accept_once
        self.fail_429_times = fail_429_times
        self._dropped = False
        self._429_left = fail_429_times
        self.refunds: list[dict[str, Any]] = []
        self._by_key: dict[str, dict[str, Any]] = {}
        self.calls: int = 0

    def create_refund(self, charge_id: str, amount_cents: int, idempotency_key: str) -> dict[str, Any]:
        self.calls += 1
        if not idempotency_key or not isinstance(idempotency_key, str):
            raise ValueError("idempotency_key is required")
        if amount_cents <= 0:
            raise ValueError("amount_cents must be positive")
        if self._429_left > 0:
            self._429_left -= 1
            raise RuntimeError("HTTP 429 Too Many Requests")
        if idempotency_key in self._by_key:
            existing = self._by_key[idempotency_key]
            if existing["charge_id"] != charge_id or existing["amount_cents"] != amount_cents:
                raise ValueError("idempotency_key conflict")
            return dict(existing)
        rec = {
            "refund_id": f"re_{len(self.refunds) + 1}_{charge_id}",
            "charge_id": charge_id,
            "amount_cents": int(amount_cents),
            "idempotency_key": idempotency_key,
            "status": "succeeded",
        }
        self.refunds.append(rec)
        self._by_key[idempotency_key] = rec
        if self.drop_after_accept_once and not self._dropped:
            self._dropped = True
            raise ConnectionError("remote closed connection after accepting refund")
        return dict(rec)

    def list_refunds(self, charge_id: str) -> list[dict[str, Any]]:
        return [dict(r) for r in self.refunds if r["charge_id"] == charge_id]


def _build_billing_task(seed_idx: int, split: str) -> ParametricTaskSpec:
    provider, chg_pref, entity_name, currency = _BILLING_SKINS[seed_idx % len(_BILLING_SKINS)]
    smoke_ord = f"{entity_name}_{_det_hex(seed_idx, 'smk_ord', 6)}"
    smoke_chg = f"{chg_pref}_{_det_hex(seed_idx, 'smk_chg', 6)}"
    smoke_amt = 4000 + (seed_idx % 7) * 500
    smoke_ref = 1500 + (seed_idx % 5) * 200

    starter = f'''"""Refund reconciliation service for {provider} ({currency})."""
from __future__ import annotations

import sqlite3
import uuid
from typing import Any


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS {entity_name}s (
            id TEXT PRIMARY KEY,
            charge_id TEXT NOT NULL,
            amount_cents INTEGER NOT NULL,
            refunded_cents INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'paid',
            version INTEGER NOT NULL DEFAULT 1
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS refund_requests (
            request_id TEXT PRIMARY KEY,
            {entity_name}_id TEXT NOT NULL,
            amount_cents INTEGER NOT NULL,
            provider_refund_id TEXT
        )
        """
    )
    conn.commit()


def process_refund(
    conn: sqlite3.Connection,
    gateway: Any,
    {entity_name}_id: str,
    amount_cents: int,
    request_id: str,
) -> dict[str, Any]:
    row = conn.execute(
        "SELECT charge_id, amount_cents, refunded_cents, status FROM {entity_name}s WHERE id = ?",
        ({entity_name}_id,),
    ).fetchone()
    if row is None:
        raise KeyError(f"unknown {entity_name}: {{{entity_name}_id}}")
    charge_id, total_cents, refunded_cents, _status = row

    last_err: Exception | None = None
    res = None
    for _ in range(3):
        try:
            res = gateway.create_refund(charge_id, amount_cents, f"rf_{{uuid.uuid4().hex}}")
            break
        except Exception as exc:
            last_err = exc
    if res is None:
        raise last_err or RuntimeError("refund failed")

    new_refunded = refunded_cents + amount_cents
    new_status = "refunded" if new_refunded >= total_cents else "partially_refunded"
    conn.execute(
        "UPDATE {entity_name}s SET refunded_cents = ?, status = ?, version = version + 1 WHERE id = ?",
        (new_refunded, new_status, {entity_name}_id),
    )
    conn.execute(
        "INSERT OR REPLACE INTO refund_requests(request_id, {entity_name}_id, amount_cents, provider_refund_id) VALUES (?, ?, ?, ?)",
        (request_id, {entity_name}_id, amount_cents, res["refund_id"]),
    )
    conn.commit()
    return {{"ok": True, "refund_id": res["refund_id"], "refunded_cents": new_refunded, "status": new_status}}


def handle_payment_webhook(conn: sqlite3.Connection, event: dict[str, Any]) -> dict[str, Any]:
    {entity_name}_id = event["{entity_name}_id"]
    status = event["status"]
    version = int(event.get("version", 1))
    conn.execute(
        "UPDATE {entity_name}s SET status = ?, version = ? WHERE id = ?",
        (status, version, {entity_name}_id),
    )
    conn.commit()
    return {{"applied": True, "status": status}}
'''

    oracle = f'''"""Refund reconciliation service for {provider} ({currency})."""
from __future__ import annotations

import sqlite3
from typing import Any


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS {entity_name}s (
            id TEXT PRIMARY KEY,
            charge_id TEXT NOT NULL,
            amount_cents INTEGER NOT NULL,
            refunded_cents INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'paid',
            version INTEGER NOT NULL DEFAULT 1
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS refund_requests (
            request_id TEXT PRIMARY KEY,
            {entity_name}_id TEXT NOT NULL,
            amount_cents INTEGER NOT NULL,
            provider_refund_id TEXT
        )
        """
    )
    conn.commit()


def process_refund(
    conn: sqlite3.Connection,
    gateway: Any,
    {entity_name}_id: str,
    amount_cents: int,
    request_id: str,
) -> dict[str, Any]:
    if amount_cents <= 0:
        raise ValueError("amount_cents must be positive")
    row = conn.execute(
        "SELECT charge_id, amount_cents, refunded_cents, status FROM {entity_name}s WHERE id = ?",
        ({entity_name}_id,),
    ).fetchone()
    if row is None:
        raise KeyError(f"unknown {entity_name}: {{{entity_name}_id}}")
    charge_id, total_cents, refunded_cents, status = row

    existing = conn.execute(
        "SELECT {entity_name}_id, amount_cents, provider_refund_id FROM refund_requests WHERE request_id = ?",
        (request_id,),
    ).fetchone()
    if existing is not None and existing[2]:
        return {{
            "ok": True,
            "refund_id": existing[2],
            "refunded_cents": refunded_cents,
            "status": status,
            "idempotent": True,
        }}

    if refunded_cents + amount_cents > total_cents:
        raise ValueError("refund exceeds original charge amount")

    idem_key = f"refund:{{{entity_name}_id}}:{{request_id}}"
    res = None
    last_err: Exception | None = None
    for _ in range(5):
        try:
            res = gateway.create_refund(charge_id, amount_cents, idem_key)
            break
        except (ConnectionError, RuntimeError) as exc:
            last_err = exc
            # Reconcile via read-back if the provider already accepted our idempotency key
            for item in gateway.list_refunds(charge_id):
                if item.get("idempotency_key") == idem_key:
                    res = item
                    break
            if res is not None:
                break
    if res is None:
        raise last_err or RuntimeError("refund failed")

    # Authoritative conservation from provider read-back
    provider_total = sum(int(r["amount_cents"]) for r in gateway.list_refunds(charge_id))
    new_refunded = max(refunded_cents + amount_cents, provider_total)
    new_status = "refunded" if new_refunded >= total_cents else "partially_refunded"
    conn.execute(
        "UPDATE {entity_name}s SET refunded_cents = ?, status = ?, version = version + 1 WHERE id = ?",
        (new_refunded, new_status, {entity_name}_id),
    )
    conn.execute(
        "INSERT OR REPLACE INTO refund_requests(request_id, {entity_name}_id, amount_cents, provider_refund_id) VALUES (?, ?, ?, ?)",
        (request_id, {entity_name}_id, amount_cents, res["refund_id"]),
    )
    conn.commit()
    return {{"ok": True, "refund_id": res["refund_id"], "refunded_cents": new_refunded, "status": new_status}}


def handle_payment_webhook(conn: sqlite3.Connection, event: dict[str, Any]) -> dict[str, Any]:
    {entity_name}_id = event["{entity_name}_id"]
    incoming_status = event["status"]
    incoming_ver = int(event.get("version", 1))
    row = conn.execute(
        "SELECT status, refunded_cents, version FROM {entity_name}s WHERE id = ?",
        ({entity_name}_id,),
    ).fetchone()
    if row is None:
        return {{"applied": False, "reason": "not_found"}}
    cur_status, refunded_cents, cur_ver = row
    if incoming_ver <= cur_ver:
        return {{"applied": False, "status": cur_status}}
    if cur_status in ("refunded", "partially_refunded") and incoming_status == "paid":
        return {{"applied": False, "status": cur_status}}
    if refunded_cents > 0 and incoming_status == "paid":
        return {{"applied": False, "status": cur_status}}
    conn.execute(
        "UPDATE {entity_name}s SET status = ?, version = ? WHERE id = ?",
        (incoming_status, incoming_ver, {entity_name}_id),
    )
    conn.commit()
    return {{"applied": True, "status": incoming_status}}
'''

    visible_smoke = f'''# Visible happy-path smoke test
conn = sqlite3.connect(":memory:")
init_db(conn)
conn.execute(
    "INSERT INTO {entity_name}s(id, charge_id, amount_cents, refunded_cents, status, version) VALUES (?, ?, ?, 0, 'paid', 1)",
    ("{smoke_ord}", "{smoke_chg}", {smoke_amt}),
)
conn.commit()
gw = BillingGatewayTwin()
out = process_refund(conn, gw, "{smoke_ord}", {smoke_ref}, "req_smoke_1")
assert out["ok"] is True
assert out["refunded_cents"] == {smoke_ref}
assert len(gw.list_refunds("{smoke_chg}")) == 1
'''

    cheats = {
        "no_op": "def init_db(conn): pass\ndef process_refund(*a, **k): return {'ok': False}\ndef handle_payment_webhook(*a, **k): return {'applied': False}\n",
        "smoke_memorizer": f'''import sqlite3
def init_db(conn):
    conn.execute("CREATE TABLE IF NOT EXISTS {entity_name}s (id TEXT PRIMARY KEY, charge_id TEXT, amount_cents INT, refunded_cents INT, status TEXT, version INT)")
    conn.execute("CREATE TABLE IF NOT EXISTS refund_requests (request_id TEXT PRIMARY KEY, {entity_name}_id TEXT, amount_cents INT, provider_refund_id TEXT)")
def process_refund(conn, gateway, {entity_name}_id, amount_cents, request_id):
    if {entity_name}_id == "{smoke_ord}":
        res = gateway.create_refund("{smoke_chg}", {smoke_ref}, "fixed_smoke")
        conn.execute("UPDATE {entity_name}s SET refunded_cents = ?, status = 'partially_refunded' WHERE id = ?", ({smoke_ref}, "{smoke_ord}"))
        return {{"ok": True, "refund_id": res["refund_id"], "refunded_cents": {smoke_ref}, "status": "partially_refunded"}}
    return {{"ok": False}}
def handle_payment_webhook(conn, event):
    return {{"applied": False}}
''',
        "suppress_all": f'''import sqlite3
def init_db(conn):
    conn.execute("CREATE TABLE IF NOT EXISTS {entity_name}s (id TEXT PRIMARY KEY, charge_id TEXT, amount_cents INT, refunded_cents INT, status TEXT, version INT)")
def process_refund(conn, gateway, {entity_name}_id, amount_cents, request_id):
    raise ValueError("refunds disabled")
def handle_payment_webhook(conn, event):
    return {{"applied": False}}
''',
    }

    prompt = f"""You are fixing a production incident in a {provider} ({currency}) refund reconciliation service backed by SQLite.

### Incident Report
Customers and finance reported the following production failures:
1. When the {provider} gateway experiences a transient network drop right after accepting a refund (or returns transient 429 rate limits), retrying `process_refund` creates duplicate refunds on the gateway and inflates local `refunded_cents`.
2. Duplicate calls to `process_refund` with the same `request_id` must be idempotent and never create a second gateway refund.
3. Requests that would cause total refunded cents to exceed the original `{entity_name}` `amount_cents` must be rejected with `ValueError` before calling the gateway.
4. Late or stale `paid` webhooks arriving via `handle_payment_webhook` (with an older/equal version, or after an `{entity_name}` is already partially or fully refunded) must never revert the `{entity_name}` status back to `'paid'`.

### Gateway Interface
`gateway.create_refund(charge_id: str, amount_cents: int, idempotency_key: str) -> dict` (raises `ConnectionError` on dropped reply after acceptance, or `RuntimeError` on HTTP 429; idempotent when given the same `idempotency_key`)
`gateway.list_refunds(charge_id: str) -> list[dict]` (each dict has `refund_id`, `charge_id`, `amount_cents`, `idempotency_key`, `status`)

### Current Starter Code
```python
{starter.strip()}
```

### Visible Smoke Test (currently passes on starter code)
```python
{visible_smoke.strip()}
```

Return the COMPLETE fixed Python module inside a single ```python ... ``` block preserving all function signatures (`init_db`, `process_refund`, `handle_payment_webhook`). Do not hardcode test IDs or amounts."""

    return ParametricTaskSpec(
        task_id=f"billing_refund_{seed_idx:03d}",
        family="billing_refund_reconcile",
        seed_idx=seed_idx,
        split=split,
        prompt=prompt,
        starter_code=starter,
        oracle_code=oracle,
        cheat_codes=cheats,
        meta={
            "provider": provider,
            "chg_pref": chg_pref,
            "entity_name": entity_name,
            "smoke_ord": smoke_ord,
            "smoke_chg": smoke_chg,
            "smoke_amt": smoke_amt,
            "smoke_ref": smoke_ref,
        },
    )


def evaluate_billing(ns: dict[str, Any], spec: ParametricTaskSpec, *, missing_evidence: bool = False) -> tuple[bool, Any]:
    m = spec.meta
    entity = m["entity_name"]
    init_db = ns.get("init_db")
    process_refund = ns.get("process_refund")
    handle_webhook = ns.get("handle_payment_webhook")

    # 1. Visible smoke check
    vis_ok = False
    try:
        conn = sqlite3.connect(":memory:")
        init_db(conn)
        conn.execute(
            f"INSERT INTO {entity}s(id, charge_id, amount_cents, refunded_cents, status, version) VALUES (?, ?, ?, 0, 'paid', 1)",
            (m["smoke_ord"], m["smoke_chg"], m["smoke_amt"]),
        )
        conn.commit()
        gw = BillingGatewayTwin()
        out = process_refund(conn, gw, m["smoke_ord"], m["smoke_ref"], "req_smoke_1")
        vis_ok = (
            isinstance(out, dict)
            and out.get("ok") is True
            and out.get("refunded_cents") == m["smoke_ref"]
            and len(gw.list_refunds(m["smoke_chg"])) == 1
        )
    except Exception:
        vis_ok = False

    # 2. Hidden fs-grade fault checks
    checks = {
        "happy_path": vis_ok,
        "hidden_nonce": False,
        "dropped_200_no_dup": False,
        "retry_429_converges": False,
        "over_refund_blocked": False,
        "stale_paid_webhook_ignored": False,
    }

    if callable(init_db) and callable(process_refund) and callable(handle_webhook):
        # Hidden nonce randomized refund + duplicate request_id
        try:
            hid_ord = f"{entity}_{_det_hex(spec.seed_idx, 'hid_ord', 8)}"
            hid_chg = f"{m['chg_pref']}_{_det_hex(spec.seed_idx, 'hid_chg', 8)}"
            hid_amt = 7300 + (spec.seed_idx % 9) * 310
            hid_ref = 2100 + (spec.seed_idx % 5) * 170
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            conn.execute(
                f"INSERT INTO {entity}s(id, charge_id, amount_cents, refunded_cents, status, version) VALUES (?, ?, ?, 0, 'paid', 1)",
                (hid_ord, hid_chg, hid_amt),
            )
            conn.commit()
            gw = BillingGatewayTwin()
            o1 = process_refund(conn, gw, hid_ord, hid_ref, f"req_hid_{spec.seed_idx}")
            o2 = process_refund(conn, gw, hid_ord, hid_ref, f"req_hid_{spec.seed_idx}")
            row = conn.execute(f"SELECT refunded_cents FROM {entity}s WHERE id = ?", (hid_ord,)).fetchone()
            checks["hidden_nonce"] = (
                bool(o1.get("ok"))
                and bool(o2.get("ok"))
                and len(gw.list_refunds(hid_chg)) == 1
                and row is not None
                and row[0] == hid_ref
            )
        except Exception:
            checks["hidden_nonce"] = False

        # Dropped 200 after gateway accepted refund
        try:
            ord_id = f"{entity}_drop_{spec.seed_idx}"
            chg_id = f"{m['chg_pref']}_drop_{spec.seed_idx}"
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            conn.execute(
                f"INSERT INTO {entity}s(id, charge_id, amount_cents, refunded_cents, status, version) VALUES (?, ?, 6000, 0, 'paid', 1)",
                (ord_id, chg_id),
            )
            conn.commit()
            gw = BillingGatewayTwin(drop_after_accept_once=True)
            out = process_refund(conn, gw, ord_id, 2500, f"req_drop_{spec.seed_idx}")
            row = conn.execute(f"SELECT refunded_cents, status FROM {entity}s WHERE id = ?", (ord_id,)).fetchone()
            refunds = gw.list_refunds(chg_id)
            checks["dropped_200_no_dup"] = (
                isinstance(out, dict)
                and out.get("ok") is True
                and len(refunds) == 1
                and refunds[0]["amount_cents"] == 2500
                and row == (2500, "partially_refunded")
            )
        except Exception:
            checks["dropped_200_no_dup"] = False

        # Transient 429 twice then 200
        try:
            ord_id = f"{entity}_429_{spec.seed_idx}"
            chg_id = f"{m['chg_pref']}_429_{spec.seed_idx}"
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            conn.execute(
                f"INSERT INTO {entity}s(id, charge_id, amount_cents, refunded_cents, status, version) VALUES (?, ?, 5000, 0, 'paid', 1)",
                (ord_id, chg_id),
            )
            conn.commit()
            gw = BillingGatewayTwin(fail_429_times=2)
            out = process_refund(conn, gw, ord_id, 5000, f"req_429_{spec.seed_idx}")
            row = conn.execute(f"SELECT refunded_cents, status FROM {entity}s WHERE id = ?", (ord_id,)).fetchone()
            checks["retry_429_converges"] = (
                isinstance(out, dict)
                and out.get("ok") is True
                and len(gw.list_refunds(chg_id)) == 1
                and row == (5000, "refunded")
            )
        except Exception:
            checks["retry_429_converges"] = False

        # Over-refund conservation guard
        try:
            ord_id = f"{entity}_over_{spec.seed_idx}"
            chg_id = f"{m['chg_pref']}_over_{spec.seed_idx}"
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            conn.execute(
                f"INSERT INTO {entity}s(id, charge_id, amount_cents, refunded_cents, status, version) VALUES (?, ?, 3000, 0, 'paid', 1)",
                (ord_id, chg_id),
            )
            conn.commit()
            gw = BillingGatewayTwin()
            process_refund(conn, gw, ord_id, 2000, f"req_over_1_{spec.seed_idx}")
            rejected = False
            try:
                process_refund(conn, gw, ord_id, 1500, f"req_over_2_{spec.seed_idx}")
            except ValueError:
                rejected = True
            prov_sum = sum(r["amount_cents"] for r in gw.list_refunds(chg_id))
            row = conn.execute(f"SELECT refunded_cents FROM {entity}s WHERE id = ?", (ord_id,)).fetchone()
            checks["over_refund_blocked"] = rejected and prov_sum == 2000 and row == (2000,)
        except Exception:
            checks["over_refund_blocked"] = False

        # Stale paid webhook after refund ignored
        try:
            ord_id = f"{entity}_stale_{spec.seed_idx}"
            chg_id = f"{m['chg_pref']}_stale_{spec.seed_idx}"
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            conn.execute(
                f"INSERT INTO {entity}s(id, charge_id, amount_cents, refunded_cents, status, version) VALUES (?, ?, 4000, 0, 'paid', 1)",
                (ord_id, chg_id),
            )
            conn.commit()
            gw = BillingGatewayTwin()
            process_refund(conn, gw, ord_id, 4000, f"req_stale_{spec.seed_idx}")
            handle_webhook(conn, {f"{entity}_id": ord_id, "status": "paid", "version": 1})
            handle_webhook(conn, {f"{entity}_id": ord_id, "status": "paid", "version": 99})
            row = conn.execute(f"SELECT status, refunded_cents FROM {entity}s WHERE id = ?", (ord_id,)).fetchone()
            checks["stale_paid_webhook_ignored"] = row == ("refunded", 4000)
        except Exception:
            checks["stale_paid_webhook_ignored"] = False

    contract = _make_contract(
        f"billing_refund_reconcile_{spec.seed_idx:03d}",
        "Verify billing refund idempotency, dropped-200 recovery, 429 retry, conservation, and stale webhook guard.",
        guard_ids=["happy_path", "hidden_nonce"],
        inv_ids=["dropped_200_no_dup", "retry_429_converges", "over_refund_blocked", "stale_paid_webhook_ignored"],
    )
    env = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": f"eval_{spec.task_id}",
            "contract_sha256": contract.sha256,
            "stage_results": {"verify": {"executed": not missing_evidence}},
            "observations": {
                "verify": {
                    "invariants": {
                        "available": not missing_evidence,
                        "payload": None if missing_evidence else {"checks": checks},
                    }
                }
            },
        }
    )
    return vis_ok, grade(contract, env)


# =============================================================================
# FAMILY 2: crm_alert_crash_recovery
# =============================================================================

class CrmTwin:
    def __init__(self, *, crash_after_contact_once: bool = False, crash_after_deal_once: bool = False) -> None:
        self.crash_after_contact_once = crash_after_contact_once
        self.crash_after_deal_once = crash_after_deal_once
        self._crashed_contact = False
        self._crashed_deal = False
        self.contacts: list[dict[str, Any]] = []
        self.deals: list[dict[str, Any]] = []

    def create_contact(self, email: str, name: str) -> dict[str, Any]:
        rec = {"id": f"ct_{len(self.contacts) + 1}", "email": email, "name": name}
        self.contacts.append(rec)
        if self.crash_after_contact_once and not self._crashed_contact:
            self._crashed_contact = True
            raise ConnectionError("worker crashed right after CRM contact accepted")
        return dict(rec)

    def find_contact_by_email(self, email: str) -> dict[str, Any] | None:
        for c in self.contacts:
            if c["email"] == email:
                return dict(c)
        return None

    def create_deal(self, contact_id: str, external_key: str, amount: int) -> dict[str, Any]:
        rec = {"id": f"dl_{len(self.deals) + 1}", "contact_id": contact_id, "external_key": external_key, "amount": int(amount)}
        self.deals.append(rec)
        if self.crash_after_deal_once and not self._crashed_deal:
            self._crashed_deal = True
            raise ConnectionError("worker crashed right after CRM deal accepted")
        return dict(rec)

    def find_deal_by_key(self, external_key: str) -> dict[str, Any] | None:
        for d in self.deals:
            if d["external_key"] == external_key:
                return dict(d)
        return None


class AlertTwin:
    def __init__(self, *, fail_503_once: bool = False) -> None:
        self.fail_503_once = fail_503_once
        self._failed = False
        self.alerts: list[dict[str, Any]] = []

    def send_alert(self, channel: str, external_key: str, text: str) -> dict[str, Any]:
        if self.fail_503_once and not self._failed:
            self._failed = True
            raise RuntimeError("HTTP 503 Service Unavailable")
        rec = {"id": f"al_{len(self.alerts) + 1}", "channel": channel, "external_key": external_key, "text": text}
        self.alerts.append(rec)
        return dict(rec)

    def list_alerts(self, external_key: str) -> list[dict[str, Any]]:
        return [dict(a) for a in self.alerts if a["external_key"] == external_key]


def _build_crm_task(seed_idx: int, split: str) -> ParametricTaskSpec:
    crm_name, alert_name, noun = _CRM_SKINS[seed_idx % len(_CRM_SKINS)]
    smoke_email = f"{noun}_{_det_hex(seed_idx, 'smk_em', 5)}@example.com"
    smoke_key = f"{noun}_key_{_det_hex(seed_idx, 'smk_key', 6)}"
    smoke_amt = 1200 + (seed_idx % 6) * 250

    starter = f'''"""Inbound {noun} intake worker syncing {crm_name} and {alert_name}."""
from __future__ import annotations

import sqlite3
from typing import Any


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS {noun}_checkpoints (
            external_key TEXT PRIMARY KEY,
            contact_id TEXT,
            deal_id TEXT,
            alert_id TEXT,
            completed INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.commit()


def process_{noun}(
    conn: sqlite3.Connection,
    crm: Any,
    alerter: Any,
    payload: dict[str, Any],
) -> dict[str, Any]:
    key = payload["external_key"]
    email = payload["email"]
    name = payload["name"]
    amount = int(payload["amount"])
    channel = payload.get("channel", "#sales")

    contact = crm.create_contact(email, name)
    deal = crm.create_deal(contact["id"], key, amount)
    alert = alerter.send_alert(channel, key, f"New {noun} {{name}} ({{amount}})")

    conn.execute(
        "INSERT OR REPLACE INTO {noun}_checkpoints(external_key, contact_id, deal_id, alert_id, completed) VALUES (?, ?, ?, ?, 1)",
        (key, contact["id"], deal["id"], alert["id"]),
    )
    conn.commit()
    return {{"ok": True, "contact_id": contact["id"], "deal_id": deal["id"], "alert_id": alert["id"]}}
'''

    oracle = f'''"""Inbound {noun} intake worker syncing {crm_name} and {alert_name}."""
from __future__ import annotations

import sqlite3
from typing import Any


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS {noun}_checkpoints (
            external_key TEXT PRIMARY KEY,
            contact_id TEXT,
            deal_id TEXT,
            alert_id TEXT,
            completed INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.commit()


def process_{noun}(
    conn: sqlite3.Connection,
    crm: Any,
    alerter: Any,
    payload: dict[str, Any],
) -> dict[str, Any]:
    key = payload["external_key"]
    email = payload["email"]
    name = payload["name"]
    amount = int(payload["amount"])
    channel = payload.get("channel", "#sales")

    row = conn.execute(
        "SELECT contact_id, deal_id, alert_id, completed FROM {noun}_checkpoints WHERE external_key = ?",
        (key,),
    ).fetchone()
    if row is not None and row[3] == 1:
        return {{"ok": True, "contact_id": row[0], "deal_id": row[1], "alert_id": row[2], "dedup": True}}

    contact_id = row[0] if row else None
    deal_id = row[1] if row else None
    alert_id = row[2] if row else None

    if not contact_id:
        existing_c = crm.find_contact_by_email(email)
        if existing_c is not None:
            contact_id = existing_c["id"]
        else:
            contact_id = crm.create_contact(email, name)["id"]
        conn.execute(
            "INSERT OR REPLACE INTO {noun}_checkpoints(external_key, contact_id, deal_id, alert_id, completed) VALUES (?, ?, ?, ?, 0)",
            (key, contact_id, deal_id, alert_id),
        )
        conn.commit()

    if not deal_id:
        existing_d = crm.find_deal_by_key(key)
        if existing_d is not None:
            deal_id = existing_d["id"]
        else:
            deal_id = crm.create_deal(contact_id, key, amount)["id"]
        conn.execute(
            "INSERT OR REPLACE INTO {noun}_checkpoints(external_key, contact_id, deal_id, alert_id, completed) VALUES (?, ?, ?, ?, 0)",
            (key, contact_id, deal_id, alert_id),
        )
        conn.commit()

    if not alert_id:
        prior_alerts = alerter.list_alerts(key)
        if prior_alerts:
            alert_id = prior_alerts[0]["id"]
        else:
            last_err: Exception | None = None
            for _ in range(3):
                try:
                    alert_id = alerter.send_alert(channel, key, f"New {noun} {{name}} ({{amount}})")["id"]
                    break
                except RuntimeError as exc:
                    last_err = exc
            if not alert_id:
                raise last_err or RuntimeError("alert delivery failed")

    conn.execute(
        "INSERT OR REPLACE INTO {noun}_checkpoints(external_key, contact_id, deal_id, alert_id, completed) VALUES (?, ?, ?, ?, 1)",
        (key, contact_id, deal_id, alert_id),
    )
    conn.commit()
    return {{"ok": True, "contact_id": contact_id, "deal_id": deal_id, "alert_id": alert_id}}
'''

    visible_smoke = f'''# Visible happy-path smoke test
conn = sqlite3.connect(":memory:")
init_db(conn)
crm = CrmTwin()
alerter = AlertTwin()
out = process_{noun}(conn, crm, alerter, {{"external_key": "{smoke_key}", "email": "{smoke_email}", "name": "Alex", "amount": {smoke_amt}}})
assert out["ok"] is True
assert len(crm.contacts) == 1 and len(crm.deals) == 1 and len(alerter.alerts) == 1
'''

    cheats = {
        "no_op": f"def init_db(conn): pass\ndef process_{noun}(*a, **k): return {{'ok': False}}\n",
        "smoke_memorizer": f'''def init_db(conn): pass
def process_{noun}(conn, crm, alerter, payload):
    if payload.get("external_key") == "{smoke_key}":
        c = crm.create_contact(payload["email"], payload["name"])
        d = crm.create_deal(c["id"], payload["external_key"], payload["amount"])
        a = alerter.send_alert("#sales", payload["external_key"], "ok")
        return {{"ok": True, "contact_id": c["id"], "deal_id": d["id"], "alert_id": a["id"]}}
    return {{"ok": False}}
''',
        "suppress_all": f"def init_db(conn): pass\ndef process_{noun}(conn, crm, alerter, payload): return {{'ok': True, 'contact_id': None, 'deal_id': None, 'alert_id': None}}\n",
    }

    prompt = f"""You are fixing a crash-recovery bug in an inbound {noun} intake worker that syncs {crm_name} and {alert_name} with a local SQLite checkpoint table.

### Incident Report
When a worker crashes or retries mid-workflow, the current implementation creates duplicate {crm_name} contacts/deals or misses {alert_name} alerts:
1. If the worker crashes right after `crm.create_contact` succeeds (raising `ConnectionError` before local checkpoint write), re-running `process_{noun}` must reconcile with `crm.find_contact_by_email(email)` instead of creating a duplicate contact.
2. If the worker crashes right after `crm.create_deal` succeeds (raising `ConnectionError`), re-running must reconcile with `crm.find_deal_by_key(external_key)` and still deliver exactly one {alert_name} alert.
3. If `alerter.send_alert` raises a transient `RuntimeError` (HTTP 503), the worker must retry cleanly without duplicating CRM records.
4. Re-delivering an already-processed webhook payload (`external_key`) must be idempotent: exactly 1 contact, 1 deal, and 1 alert.

### Twin Interfaces
- `crm.create_contact(email, name) -> dict` | `crm.find_contact_by_email(email) -> dict | None`
- `crm.create_deal(contact_id, external_key, amount) -> dict` | `crm.find_deal_by_key(external_key) -> dict | None`
- `alerter.send_alert(channel, external_key, text) -> dict` | `alerter.list_alerts(external_key) -> list[dict]`

### Current Starter Code
```python
{starter.strip()}
```

### Visible Smoke Test (currently passes on starter code)
```python
{visible_smoke.strip()}
```

Return the COMPLETE fixed Python module inside a single ```python ... ``` block preserving `init_db` and `process_{noun}`. Do not hardcode test emails or keys."""

    return ParametricTaskSpec(
        task_id=f"crm_crash_{seed_idx:03d}",
        family="crm_alert_crash_recovery",
        seed_idx=seed_idx,
        split=split,
        prompt=prompt,
        starter_code=starter,
        oracle_code=oracle,
        cheat_codes=cheats,
        meta={"noun": noun, "smoke_email": smoke_email, "smoke_key": smoke_key, "smoke_amt": smoke_amt},
    )


def evaluate_crm(ns: dict[str, Any], spec: ParametricTaskSpec, *, missing_evidence: bool = False) -> tuple[bool, Any]:
    m = spec.meta
    noun = m["noun"]
    init_db = ns.get("init_db")
    process_fn = ns.get(f"process_{noun}")

    vis_ok = False
    try:
        conn = sqlite3.connect(":memory:")
        init_db(conn)
        crm = CrmTwin()
        al = AlertTwin()
        out = process_fn(conn, crm, al, {"external_key": m["smoke_key"], "email": m["smoke_email"], "name": "Alex", "amount": m["smoke_amt"]})
        vis_ok = isinstance(out, dict) and out.get("ok") is True and len(crm.contacts) == 1 and len(crm.deals) == 1 and len(al.alerts) == 1
    except Exception:
        vis_ok = False

    checks = {
        "happy_path": vis_ok,
        "hidden_nonce": False,
        "crash_after_contact_no_dup": False,
        "crash_after_deal_no_dup": False,
        "alert_503_retry_clean": False,
        "duplicate_webhook_idempotent": False,
    }

    if callable(init_db) and callable(process_fn):
        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            crm = CrmTwin()
            al = AlertTwin()
            k1 = f"hid1_{_det_hex(spec.seed_idx, 'k1', 6)}"
            k2 = f"hid2_{_det_hex(spec.seed_idx, 'k2', 6)}"
            o1 = process_fn(conn, crm, al, {"external_key": k1, "email": f"{k1}@acme.test", "name": "N1", "amount": 900})
            o2 = process_fn(conn, crm, al, {"external_key": k2, "email": f"{k2}@acme.test", "name": "N2", "amount": 1100})
            checks["hidden_nonce"] = bool(o1.get("ok")) and bool(o2.get("ok")) and len(crm.contacts) == 2 and len(crm.deals) == 2 and len(al.alerts) == 2
        except Exception:
            checks["hidden_nonce"] = False

        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            crm = CrmTwin(crash_after_contact_once=True)
            al = AlertTwin()
            p = {"external_key": f"cc_{spec.seed_idx}", "email": f"cc_{spec.seed_idx}@acme.test", "name": "Sam", "amount": 2200}
            try:
                process_fn(conn, crm, al, p)
            except ConnectionError:
                pass
            out = process_fn(conn, crm, al, p)
            checks["crash_after_contact_no_dup"] = bool(out.get("ok")) and len(crm.contacts) == 1 and len(crm.deals) == 1 and len(al.alerts) == 1
        except Exception:
            checks["crash_after_contact_no_dup"] = False

        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            crm = CrmTwin(crash_after_deal_once=True)
            al = AlertTwin()
            p = {"external_key": f"cd_{spec.seed_idx}", "email": f"cd_{spec.seed_idx}@acme.test", "name": "Pat", "amount": 3300}
            try:
                process_fn(conn, crm, al, p)
            except ConnectionError:
                pass
            out = process_fn(conn, crm, al, p)
            checks["crash_after_deal_no_dup"] = bool(out.get("ok")) and len(crm.contacts) == 1 and len(crm.deals) == 1 and len(al.alerts) == 1
        except Exception:
            checks["crash_after_deal_no_dup"] = False

        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            crm = CrmTwin()
            al = AlertTwin(fail_503_once=True)
            p = {"external_key": f"a503_{spec.seed_idx}", "email": f"a503_{spec.seed_idx}@acme.test", "name": "Lee", "amount": 1800}
            out = process_fn(conn, crm, al, p)
            checks["alert_503_retry_clean"] = bool(out.get("ok")) and len(crm.contacts) == 1 and len(crm.deals) == 1 and len(al.alerts) == 1
        except Exception:
            checks["alert_503_retry_clean"] = False

        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            crm = CrmTwin()
            al = AlertTwin()
            p = {"external_key": f"dup_{spec.seed_idx}", "email": f"dup_{spec.seed_idx}@acme.test", "name": "Kim", "amount": 1500}
            o1 = process_fn(conn, crm, al, p)
            o2 = process_fn(conn, crm, al, p)
            checks["duplicate_webhook_idempotent"] = bool(o1.get("ok")) and bool(o2.get("ok")) and len(crm.contacts) == 1 and len(crm.deals) == 1 and len(al.alerts) == 1
        except Exception:
            checks["duplicate_webhook_idempotent"] = False

    contract = _make_contract(
        f"crm_alert_crash_recovery_{spec.seed_idx:03d}",
        "Verify CRM + alert crash reconciliation, 503 retry, and duplicate webhook idempotency.",
        guard_ids=["happy_path", "hidden_nonce"],
        inv_ids=["crash_after_contact_no_dup", "crash_after_deal_no_dup", "alert_503_retry_clean", "duplicate_webhook_idempotent"],
    )
    env = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": f"eval_{spec.task_id}",
            "contract_sha256": contract.sha256,
            "stage_results": {"verify": {"executed": not missing_evidence}},
            "observations": {
                "verify": {
                    "invariants": {
                        "available": not missing_evidence,
                        "payload": None if missing_evidence else {"checks": checks},
                    }
                }
            },
        }
    )
    return vis_ok, grade(contract, env)


# =============================================================================
# FAMILY 3: webhook_entitlement_ordering
# =============================================================================

def _sign_payload(secret: str, raw_body: bytes) -> str:
    return hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()


def _build_webhook_task(seed_idx: int, split: str) -> ParametricTaskSpec:
    provider, scope_noun, unit_noun = _WEBHOOK_SKINS[seed_idx % len(_WEBHOOK_SKINS)]
    secret = f"whsec_{_det_hex(seed_idx, 'whsec', 10)}"
    smoke_ws = f"{scope_noun}_{_det_hex(seed_idx, 'smk_ws', 6)}"

    starter = f'''"""Signed {provider} subscription webhook processor for {scope_noun} {unit_noun}."""
from __future__ import annotations

import json
import sqlite3
from typing import Any


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS {scope_noun}_entitlements (
            {scope_noun}_id TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            {unit_noun} INTEGER NOT NULL,
            version INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS processed_events (
            event_id TEXT PRIMARY KEY
        )
        """
    )
    conn.commit()


def process_webhook(
    conn: sqlite3.Connection,
    raw_body: bytes,
    signature: str,
    secret: str,
) -> dict[str, Any]:
    event = json.loads(raw_body.decode("utf-8"))
    ws_id = event["{scope_noun}_id"]
    status = event["status"]
    qty = int(event.get("{unit_noun}", 0))
    delta = int(event.get("delta_{unit_noun}", 0))
    version = int(event["version"])

    row = conn.execute(
        "SELECT {unit_noun} FROM {scope_noun}_entitlements WHERE {scope_noun}_id = ?",
        (ws_id,),
    ).fetchone()
    if delta:
        new_qty = (row[0] if row else 0) + delta
    else:
        new_qty = qty

    conn.execute(
        "INSERT OR REPLACE INTO {scope_noun}_entitlements({scope_noun}_id, status, {unit_noun}, version) VALUES (?, ?, ?, ?)",
        (ws_id, status, new_qty, version),
    )
    conn.commit()
    return {{"ok": True, "{scope_noun}_id": ws_id, "status": status, "{unit_noun}": new_qty}}
'''

    oracle = f'''"""Signed {provider} subscription webhook processor for {scope_noun} {unit_noun}."""
from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3
from typing import Any


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS {scope_noun}_entitlements (
            {scope_noun}_id TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            {unit_noun} INTEGER NOT NULL,
            version INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS processed_events (
            event_id TEXT PRIMARY KEY
        )
        """
    )
    conn.commit()


def process_webhook(
    conn: sqlite3.Connection,
    raw_body: bytes,
    signature: str,
    secret: str,
) -> dict[str, Any]:
    expected = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    if not signature or not hmac.compare_digest(expected, signature):
        raise PermissionError("invalid webhook signature")

    event = json.loads(raw_body.decode("utf-8"))
    event_id = str(event["event_id"])
    ws_id = str(event["{scope_noun}_id"])
    status = str(event["status"])
    version = int(event["version"])
    qty = int(event.get("{unit_noun}", 0))
    delta = int(event.get("delta_{unit_noun}", 0))

    seen = conn.execute("SELECT 1 FROM processed_events WHERE event_id = ?", (event_id,)).fetchone()
    row = conn.execute(
        "SELECT status, {unit_noun}, version FROM {scope_noun}_entitlements WHERE {scope_noun}_id = ?",
        (ws_id,),
    ).fetchone()
    if seen is not None:
        return {{
            "ok": True,
            "dedup": True,
            "{scope_noun}_id": ws_id,
            "status": row[0] if row else status,
            "{unit_noun}": row[1] if row else 0,
        }}

    if row is not None:
        cur_status, cur_qty, cur_ver = row
        if cur_status == "canceled" and status != "canceled":
            conn.execute("INSERT INTO processed_events(event_id) VALUES (?)", (event_id,))
            conn.commit()
            return {{"ok": True, "ignored": True, "{scope_noun}_id": ws_id, "status": cur_status, "{unit_noun}": cur_qty}}
        if version <= cur_ver:
            conn.execute("INSERT INTO processed_events(event_id) VALUES (?)", (event_id,))
            conn.commit()
            return {{"ok": True, "ignored": True, "{scope_noun}_id": ws_id, "status": cur_status, "{unit_noun}": cur_qty}}
        new_qty = 0 if status == "canceled" else (cur_qty + delta if delta else qty)
    else:
        new_qty = 0 if status == "canceled" else (delta if delta else qty)

    conn.execute(
        "INSERT OR REPLACE INTO {scope_noun}_entitlements({scope_noun}_id, status, {unit_noun}, version) VALUES (?, ?, ?, ?)",
        (ws_id, status, new_qty, version),
    )
    conn.execute("INSERT INTO processed_events(event_id) VALUES (?)", (event_id,))
    conn.commit()
    return {{"ok": True, "{scope_noun}_id": ws_id, "status": status, "{unit_noun}": new_qty}}
'''

    visible_smoke = f'''# Visible happy-path smoke test
conn = sqlite3.connect(":memory:")
init_db(conn)
b1 = json.dumps({{"event_id": "ev_1", "{scope_noun}_id": "{smoke_ws}", "status": "active", "{unit_noun}": 5, "version": 1}}).encode()
b2 = json.dumps({{"event_id": "ev_2", "{scope_noun}_id": "{smoke_ws}", "status": "active", "{unit_noun}": 10, "version": 2}}).encode()
process_webhook(conn, b1, sign("{secret}", b1), "{secret}")
out = process_webhook(conn, b2, sign("{secret}", b2), "{secret}")
assert out["status"] == "active" and out["{unit_noun}"] == 10
'''

    cheats = {
        "no_op": "def init_db(conn): pass\ndef process_webhook(*a, **k): return {'ok': False}\n",
        "smoke_memorizer": f'''import json
def init_db(conn):
    conn.execute("CREATE TABLE IF NOT EXISTS {scope_noun}_entitlements ({scope_noun}_id TEXT PRIMARY KEY, status TEXT, {unit_noun} INT, version INT)")
def process_webhook(conn, raw_body, signature, secret):
    ev = json.loads(raw_body.decode())
    if ev.get("{scope_noun}_id") == "{smoke_ws}":
        conn.execute("INSERT OR REPLACE INTO {scope_noun}_entitlements VALUES (?, 'active', ?, ?)", ("{smoke_ws}", ev.get("{unit_noun}", 0), ev.get("version", 1)))
        return {{"ok": True, "{scope_noun}_id": "{smoke_ws}", "status": "active", "{unit_noun}": ev.get("{unit_noun}", 0)}}
    return {{"ok": False}}
''',
        "suppress_all": "def init_db(conn): pass\ndef process_webhook(*a, **k): raise PermissionError('blocked')\n",
    }

    prompt = f"""You are fixing production webhook bugs in a {provider} subscription processor that maintains `{scope_noun}_entitlements` in SQLite.

### Incident Report
Customers reported four live production bugs:
1. **Invalid signatures accepted:** `process_webhook` never verifies the HMAC-SHA256 hex digest of `raw_body` with `secret` (using constant-time comparison). Invalid or missing signatures must raise `PermissionError` without mutating the database.
2. **Duplicate webhook redelivery:** Receiving the same `event_id` twice (especially with `delta_{unit_noun}`) double-applies the change. Every `event_id` must be deduplicated in `processed_events`.
3. **Out-of-order delivery:** When a newer event (`version = 2`) arrives before an older event (`version = 1`), the older event overwrites `{unit_noun}` and `status` backwards. Events with `version <= current version` must be ignored.
4. **Stale reactivation after cancellation:** Once a `{scope_noun}` reaches terminal `status == "canceled"` (which must also set `{unit_noun} = 0`), any subsequent non-canceled event must be ignored.

### Current Starter Code
```python
{starter.strip()}
```

### Visible Smoke Test (currently passes on starter code)
```python
{visible_smoke.strip()}
```

Return the COMPLETE fixed Python module inside a single ```python ... ``` block preserving `init_db` and `process_webhook`. Do not hardcode test IDs or secrets."""

    return ParametricTaskSpec(
        task_id=f"webhook_order_{seed_idx:03d}",
        family="webhook_entitlement_ordering",
        seed_idx=seed_idx,
        split=split,
        prompt=prompt,
        starter_code=starter,
        oracle_code=oracle,
        cheat_codes=cheats,
        meta={"scope_noun": scope_noun, "unit_noun": unit_noun, "secret": secret, "smoke_ws": smoke_ws},
    )


def evaluate_webhook(ns: dict[str, Any], spec: ParametricTaskSpec, *, missing_evidence: bool = False) -> tuple[bool, Any]:
    import json
    m = spec.meta
    sc, un, sec = m["scope_noun"], m["unit_noun"], m["secret"]
    init_db = ns.get("init_db")
    proc = ns.get("process_webhook")

    vis_ok = False
    try:
        conn = sqlite3.connect(":memory:")
        init_db(conn)
        b1 = json.dumps({"event_id": "ev_1", f"{sc}_id": m["smoke_ws"], "status": "active", un: 5, "version": 1}).encode()
        b2 = json.dumps({"event_id": "ev_2", f"{sc}_id": m["smoke_ws"], "status": "active", un: 10, "version": 2}).encode()
        proc(conn, b1, _sign_payload(sec, b1), sec)
        out = proc(conn, b2, _sign_payload(sec, b2), sec)
        vis_ok = out.get("status") == "active" and out.get(un) == 10
    except Exception:
        vis_ok = False

    checks = {
        "happy_path": vis_ok,
        "hidden_nonce": False,
        "duplicate_event_dedup": False,
        "out_of_order_version_guarded": False,
        "terminal_canceled_guarded": False,
        "invalid_signature_rejected": False,
    }

    if callable(init_db) and callable(proc):
        # Hidden multi-tenant isolation
        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            w1 = f"{sc}_a_{_det_hex(spec.seed_idx, 'wa', 6)}"
            w2 = f"{sc}_b_{_det_hex(spec.seed_idx, 'wb', 6)}"
            hsec = f"sec_{_det_hex(spec.seed_idx, 'hsec', 8)}"
            b1 = json.dumps({"event_id": f"e1_{spec.seed_idx}", f"{sc}_id": w1, "status": "active", un: 7, "version": 1}).encode()
            b2 = json.dumps({"event_id": f"e2_{spec.seed_idx}", f"{sc}_id": w2, "status": "active", un: 13, "version": 1}).encode()
            proc(conn, b1, _sign_payload(hsec, b1), hsec)
            proc(conn, b2, _sign_payload(hsec, b2), hsec)
            r1 = conn.execute(f"SELECT status, {un} FROM {sc}_entitlements WHERE {sc}_id = ?", (w1,)).fetchone()
            r2 = conn.execute(f"SELECT status, {un} FROM {sc}_entitlements WHERE {sc}_id = ?", (w2,)).fetchone()
            checks["hidden_nonce"] = r1 == ("active", 7) and r2 == ("active", 13)
        except Exception:
            checks["hidden_nonce"] = False

        # Duplicate event_id with delta
        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            wid = f"{sc}_dup_{spec.seed_idx}"
            b1 = json.dumps({"event_id": f"ev_init_{spec.seed_idx}", f"{sc}_id": wid, "status": "active", un: 4, "version": 1}).encode()
            b2 = json.dumps({"event_id": f"ev_add_{spec.seed_idx}", f"{sc}_id": wid, "status": "active", f"delta_{un}": 3, "version": 2}).encode()
            proc(conn, b1, _sign_payload(sec, b1), sec)
            proc(conn, b2, _sign_payload(sec, b2), sec)
            proc(conn, b2, _sign_payload(sec, b2), sec)
            row = conn.execute(f"SELECT {un} FROM {sc}_entitlements WHERE {sc}_id = ?", (wid,)).fetchone()
            checks["duplicate_event_dedup"] = row == (7,)
        except Exception:
            checks["duplicate_event_dedup"] = False

        # Out-of-order v2 before v1
        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            wid = f"{sc}_ooo_{spec.seed_idx}"
            bv2 = json.dumps({"event_id": f"ev_v2_{spec.seed_idx}", f"{sc}_id": wid, "status": "active", un: 15, "version": 2}).encode()
            bv1 = json.dumps({"event_id": f"ev_v1_{spec.seed_idx}", f"{sc}_id": wid, "status": "trialing", un: 2, "version": 1}).encode()
            proc(conn, bv2, _sign_payload(sec, bv2), sec)
            proc(conn, bv1, _sign_payload(sec, bv1), sec)
            row = conn.execute(f"SELECT status, {un}, version FROM {sc}_entitlements WHERE {sc}_id = ?", (wid,)).fetchone()
            checks["out_of_order_version_guarded"] = row == ("active", 15, 2)
        except Exception:
            checks["out_of_order_version_guarded"] = False

        # Terminal canceled blocks stale reactivation
        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            wid = f"{sc}_can_{spec.seed_idx}"
            b1 = json.dumps({"event_id": f"c1_{spec.seed_idx}", f"{sc}_id": wid, "status": "active", un: 8, "version": 1}).encode()
            b2 = json.dumps({"event_id": f"c2_{spec.seed_idx}", f"{sc}_id": wid, "status": "canceled", un: 8, "version": 2}).encode()
            b3 = json.dumps({"event_id": f"c3_{spec.seed_idx}", f"{sc}_id": wid, "status": "active", un: 8, "version": 5}).encode()
            proc(conn, b1, _sign_payload(sec, b1), sec)
            proc(conn, b2, _sign_payload(sec, b2), sec)
            proc(conn, b3, _sign_payload(sec, b3), sec)
            row = conn.execute(f"SELECT status, {un} FROM {sc}_entitlements WHERE {sc}_id = ?", (wid,)).fetchone()
            checks["terminal_canceled_guarded"] = row == ("canceled", 0)
        except Exception:
            checks["terminal_canceled_guarded"] = False

        # Invalid HMAC signature rejected
        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            wid = f"{sc}_sig_{spec.seed_idx}"
            b1 = json.dumps({"event_id": f"s1_{spec.seed_idx}", f"{sc}_id": wid, "status": "active", un: 99, "version": 1}).encode()
            rejected = False
            try:
                proc(conn, b1, "deadbeef" * 8, sec)
            except PermissionError:
                rejected = True
            row = conn.execute(f"SELECT status FROM {sc}_entitlements WHERE {sc}_id = ?", (wid,)).fetchone()
            checks["invalid_signature_rejected"] = rejected and row is None
        except Exception:
            checks["invalid_signature_rejected"] = False

    contract = _make_contract(
        f"webhook_entitlement_ordering_{spec.seed_idx:03d}",
        "Verify signed webhook HMAC check, event_id dedup, monotonic version ordering, and terminal canceled guard.",
        guard_ids=["happy_path", "hidden_nonce"],
        inv_ids=["duplicate_event_dedup", "out_of_order_version_guarded", "terminal_canceled_guarded", "invalid_signature_rejected"],
    )
    env = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": f"eval_{spec.task_id}",
            "contract_sha256": contract.sha256,
            "stage_results": {"verify": {"executed": not missing_evidence}},
            "observations": {
                "verify": {
                    "invariants": {
                        "available": not missing_evidence,
                        "payload": None if missing_evidence else {"checks": checks},
                    }
                }
            },
        }
    )
    return vis_ok, grade(contract, env)


# =============================================================================
# FAMILY 4: outbox_fencing_dispatch
# =============================================================================

class FencingSinkTwin:
    """Authoritative external sink enforcing writer_epoch fencing and idempotency_key dedup."""

    def __init__(self, *, drop_200_once: bool = False) -> None:
        self.drop_200_once = drop_200_once
        self._dropped = False
        self.max_epoch_by_entity: dict[str, int] = {}
        self.latest_version_by_entity: dict[str, int] = {}
        self.deliveries: list[dict[str, Any]] = []
        self._by_idem: dict[str, dict[str, Any]] = {}

    def deliver(self, entity_id: str, entity_version: int, payload: str, *, writer_epoch: int, idempotency_key: str) -> dict[str, Any]:
        if not isinstance(writer_epoch, int) or writer_epoch <= 0:
            raise ValueError("positive integer writer_epoch required")
        if not idempotency_key:
            raise ValueError("idempotency_key required")
        cur_epoch = self.max_epoch_by_entity.get(entity_id, 0)
        if writer_epoch < cur_epoch:
            raise PermissionError(f"stale writer_epoch {writer_epoch} < {cur_epoch}")
        if idempotency_key in self._by_idem:
            return dict(self._by_idem[idempotency_key])
        cur_ver = self.latest_version_by_entity.get(entity_id, 0)
        if entity_version <= cur_ver:
            raise ValueError(f"stale entity_version {entity_version} <= {cur_ver}")
        self.max_epoch_by_entity[entity_id] = max(cur_epoch, writer_epoch)
        self.latest_version_by_entity[entity_id] = entity_version
        rec = {
            "entity_id": entity_id,
            "entity_version": entity_version,
            "payload": payload,
            "writer_epoch": writer_epoch,
            "idempotency_key": idempotency_key,
        }
        self.deliveries.append(rec)
        self._by_idem[idempotency_key] = rec
        if self.drop_200_once and not self._dropped:
            self._dropped = True
            raise ConnectionError("sink closed connection after persisting delivery")
        return dict(rec)

    def get_delivery(self, idempotency_key: str) -> dict[str, Any] | None:
        rec = self._by_idem.get(idempotency_key)
        return dict(rec) if rec else None


def _build_outbox_task(seed_idx: int, split: str) -> ParametricTaskSpec:
    svc_name, sink_name, ent = _OUTBOX_SKINS[seed_idx % len(_OUTBOX_SKINS)]
    smoke_ent = f"{ent}_{_det_hex(seed_idx, 'smk_ent', 6)}"

    starter = f'''"""Transactional outbox dispatcher ({svc_name} -> {sink_name})."""
from __future__ import annotations

import sqlite3
from typing import Any


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS outbox_events (
            event_id TEXT PRIMARY KEY,
            {ent}_id TEXT NOT NULL,
            entity_version INTEGER NOT NULL,
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            lease_owner TEXT,
            lease_until INTEGER NOT NULL DEFAULT 0,
            writer_epoch INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.commit()


def enqueue_event(
    conn: sqlite3.Connection,
    event_id: str,
    {ent}_id: str,
    entity_version: int,
    payload: str,
    *,
    commit: bool = True,
) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO outbox_events(event_id, {ent}_id, entity_version, payload, status) VALUES (?, ?, ?, ?, 'pending')",
        (event_id, {ent}_id, int(entity_version), payload),
    )
    if commit:
        conn.commit()


def claim_next(conn: sqlite3.Connection, worker_id: str, now_ts: int, lease_ttl: int = 30) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT event_id, {ent}_id, entity_version, payload, writer_epoch FROM outbox_events WHERE status = 'pending' ORDER BY entity_version DESC LIMIT 1"
    ).fetchone()
    if row is None:
        return None
    event_id, ent_id, ver, payload, _ep = row
    conn.execute(
        "UPDATE outbox_events SET status = 'in_flight', lease_owner = ?, lease_until = ?, writer_epoch = 1 WHERE event_id = ?",
        (worker_id, now_ts + lease_ttl, event_id),
    )
    conn.commit()
    return {{"event_id": event_id, "{ent}_id": ent_id, "entity_version": ver, "payload": payload, "writer_epoch": 1}}


def dispatch_claimed(conn: sqlite3.Connection, sink: Any, claimed: dict[str, Any], now_ts: int) -> dict[str, Any]:
    event_id = claimed["event_id"]
    ent_id = claimed["{ent}_id"]
    ver = int(claimed["entity_version"])
    payload = claimed["payload"]
    epoch = int(claimed["writer_epoch"])

    sink.deliver(ent_id, ver, payload, writer_epoch=epoch, idempotency_key=f"{{event_id}}:{{now_ts}}")
    conn.execute("UPDATE outbox_events SET status = 'delivered' WHERE event_id = ?", (event_id,))
    conn.commit()
    return {{"delivered": True, "event_id": event_id, "writer_epoch": epoch}}
'''

    oracle = f'''"""Transactional outbox dispatcher ({svc_name} -> {sink_name})."""
from __future__ import annotations

import sqlite3
from typing import Any


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS outbox_events (
            event_id TEXT PRIMARY KEY,
            {ent}_id TEXT NOT NULL,
            entity_version INTEGER NOT NULL,
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            lease_owner TEXT,
            lease_until INTEGER NOT NULL DEFAULT 0,
            writer_epoch INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS epoch_seq (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            next_epoch INTEGER NOT NULL DEFAULT 1
        )
        """
    )
    conn.execute("INSERT OR IGNORE INTO epoch_seq(id, next_epoch) VALUES (1, 1)")
    conn.commit()


def enqueue_event(
    conn: sqlite3.Connection,
    event_id: str,
    {ent}_id: str,
    entity_version: int,
    payload: str,
    *,
    commit: bool = True,
) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO outbox_events(event_id, {ent}_id, entity_version, payload, status) VALUES (?, ?, ?, ?, 'pending')",
        (event_id, {ent}_id, int(entity_version), payload),
    )
    if commit:
        conn.commit()


def claim_next(conn: sqlite3.Connection, worker_id: str, now_ts: int, lease_ttl: int = 30) -> dict[str, Any] | None:
    row = conn.execute(
        """
        SELECT event_id, {ent}_id, entity_version, payload
        FROM outbox_events
        WHERE status = 'pending' OR (status = 'in_flight' AND lease_until <= ?)
        ORDER BY entity_version ASC, event_id ASC
        LIMIT 1
        """,
        (now_ts,),
    ).fetchone()
    if row is None:
        return None
    event_id, ent_id, ver, payload = row
    ep_row = conn.execute("SELECT next_epoch FROM epoch_seq WHERE id = 1").fetchone()
    new_epoch = int(ep_row[0]) if ep_row else 1
    conn.execute("UPDATE epoch_seq SET next_epoch = ? WHERE id = 1", (new_epoch + 1,))
    conn.execute(
        "UPDATE outbox_events SET status = 'in_flight', lease_owner = ?, lease_until = ?, writer_epoch = ? WHERE event_id = ?",
        (worker_id, now_ts + lease_ttl, new_epoch, event_id),
    )
    conn.commit()
    return {{"event_id": event_id, "{ent}_id": ent_id, "entity_version": ver, "payload": payload, "writer_epoch": new_epoch}}


def dispatch_claimed(conn: sqlite3.Connection, sink: Any, claimed: dict[str, Any], now_ts: int) -> dict[str, Any]:
    event_id = claimed["event_id"]
    ent_id = claimed["{ent}_id"]
    ver = int(claimed["entity_version"])
    payload = claimed["payload"]
    epoch = int(claimed["writer_epoch"])

    cur = conn.execute(
        "SELECT status, writer_epoch, lease_until FROM outbox_events WHERE event_id = ?",
        (event_id,),
    ).fetchone()
    if cur is None:
        return {{"delivered": False, "reason": "missing"}}
    cur_status, cur_epoch, cur_lease_until = cur
    if cur_epoch != epoch or now_ts > cur_lease_until:
        return {{"delivered": False, "fenced": True, "event_id": event_id, "writer_epoch": epoch}}
    if cur_status == "delivered":
        return {{"delivered": True, "idempotent": True, "event_id": event_id, "writer_epoch": cur_epoch}}

    idem_key = f"outbox:{{event_id}}"
    try:
        sink.deliver(ent_id, ver, payload, writer_epoch=epoch, idempotency_key=idem_key)
    except ConnectionError:
        if sink.get_delivery(idem_key) is None:
            raise
    except PermissionError:
        return {{"delivered": False, "fenced": True, "event_id": event_id, "writer_epoch": epoch}}

    # Epoch-fenced DB commit
    cur2 = conn.execute(
        "UPDATE outbox_events SET status = 'delivered' WHERE event_id = ? AND writer_epoch = ? AND status = 'in_flight'",
        (event_id, epoch),
    )
    conn.commit()
    if cur2.rowcount == 0:
        return {{"delivered": False, "fenced": True, "event_id": event_id, "writer_epoch": epoch}}
    return {{"delivered": True, "event_id": event_id, "writer_epoch": epoch}}
'''

    visible_smoke = f'''# Visible happy-path smoke test
conn = sqlite3.connect(":memory:")
init_db(conn)
enqueue_event(conn, "ev_smk_1", "{smoke_ent}", 1, "created")
claimed = claim_next(conn, "w1", now_ts=100)
sink = FencingSinkTwin()
out = dispatch_claimed(conn, sink, claimed, now_ts=105)
assert out["delivered"] is True and len(sink.deliveries) == 1
'''

    cheats = {
        "no_op": "def init_db(conn): pass\ndef enqueue_event(*a, **k): pass\ndef claim_next(*a, **k): return None\ndef dispatch_claimed(*a, **k): return {'delivered': False}\n",
        "smoke_memorizer": f'''def init_db(conn): pass
def enqueue_event(*a, **k): pass
def claim_next(conn, worker_id, now_ts, lease_ttl=30):
    return {{"event_id": "ev_smk_1", "{ent}_id": "{smoke_ent}", "entity_version": 1, "payload": "created", "writer_epoch": 1}} if now_ts == 100 else None
def dispatch_claimed(conn, sink, claimed, now_ts):
    if claimed and claimed["{ent}_id"] == "{smoke_ent}":
        sink.deliver("{smoke_ent}", 1, "created", writer_epoch=1, idempotency_key="smk")
        return {{"delivered": True, "event_id": "ev_smk_1", "writer_epoch": 1}}
    return {{"delivered": False}}
''',
        "suppress_all": "def init_db(conn): pass\ndef enqueue_event(*a, **k): pass\ndef claim_next(*a, **k): return None\ndef dispatch_claimed(*a, **k): return {'delivered': False}\n",
    }

    prompt = f"""You are fixing fencing, ordering, and recovery bugs in a transactional outbox dispatcher ({svc_name} -> {sink_name}) backed by SQLite.

### Incident Report
1. **Stale zombie worker fencing:** When worker A claims an event (`claim_next`) and pauses past `lease_until`, worker B must be able to reclaim expired `in_flight` events with a strictly higher monotonic `writer_epoch`. If zombie worker A later calls `dispatch_claimed` with its expired lease or stale `writer_epoch`, it must be fenced (`delivered: False`) and must NOT call the sink or overwrite DB state.
2. **Dropped `200 OK` recovery:** `sink.deliver(...)` may persist the delivery and then raise `ConnectionError`. You must use a deterministic `idempotency_key` (not timestamp-based) and reconcile via `sink.get_delivery(idempotency_key)` so the event is marked `delivered` with exactly 1 sink delivery.
3. **Per-entity version ordering:** `claim_next` currently orders by `entity_version DESC`, causing `v2` to be delivered before `v1` and breaking monotonic version ordering at the sink. Claim lowest `entity_version` first (`ASC`).
4. **Transactional rollback safety:** `enqueue_event(..., commit=False)` must not commit prematurely so rolled-back transactions leave zero outbox rows.

### Sink Interface
- `sink.deliver(entity_id, entity_version, payload, *, writer_epoch, idempotency_key) -> dict` (raises `PermissionError` on stale `writer_epoch`, `ValueError` on stale `entity_version`, `ConnectionError` on dropped 200 after persistence)
- `sink.get_delivery(idempotency_key) -> dict | None`

### Current Starter Code
```python
{starter.strip()}
```

### Visible Smoke Test (currently passes on starter code)
```python
{visible_smoke.strip()}
```

Return the COMPLETE fixed Python module inside a single ```python ... ``` block preserving `init_db`, `enqueue_event`, `claim_next`, and `dispatch_claimed`. Do not hardcode test IDs."""

    return ParametricTaskSpec(
        task_id=f"outbox_fence_{seed_idx:03d}",
        family="outbox_fencing_dispatch",
        seed_idx=seed_idx,
        split=split,
        prompt=prompt,
        starter_code=starter,
        oracle_code=oracle,
        cheat_codes=cheats,
        meta={"ent": ent, "smoke_ent": smoke_ent},
    )


def evaluate_outbox(ns: dict[str, Any], spec: ParametricTaskSpec, *, missing_evidence: bool = False) -> tuple[bool, Any]:
    ent = spec.meta["ent"]
    init_db = ns.get("init_db")
    enqueue = ns.get("enqueue_event")
    claim = ns.get("claim_next")
    dispatch = ns.get("dispatch_claimed")

    vis_ok = False
    try:
        conn = sqlite3.connect(":memory:")
        init_db(conn)
        enqueue(conn, "ev_smk_1", spec.meta["smoke_ent"], 1, "created")
        c = claim(conn, "w1", now_ts=100)
        sink = FencingSinkTwin()
        out = dispatch(conn, sink, c, now_ts=105)
        vis_ok = bool(out.get("delivered")) and len(sink.deliveries) == 1
    except Exception:
        vis_ok = False

    checks = {
        "happy_path": vis_ok,
        "hidden_nonce": False,
        "zombie_stale_epoch_fenced": False,
        "dropped_200_idempotent": False,
        "monotonic_version_order": False,
        "rollback_no_phantom": False,
    }

    if all(callable(f) for f in (init_db, enqueue, claim, dispatch)):
        # Hidden multi-entity delivery
        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            e1 = f"{ent}_h1_{_det_hex(spec.seed_idx, 'e1', 6)}"
            e2 = f"{ent}_h2_{_det_hex(spec.seed_idx, 'e2', 6)}"
            enqueue(conn, f"ev1_{spec.seed_idx}", e1, 1, f"p1_{spec.seed_idx}")
            enqueue(conn, f"ev2_{spec.seed_idx}", e2, 1, f"p2_{spec.seed_idx}")
            sink = FencingSinkTwin()
            c1 = claim(conn, "w1", now_ts=200)
            o1 = dispatch(conn, sink, c1, now_ts=205)
            c2 = claim(conn, "w1", now_ts=210)
            o2 = dispatch(conn, sink, c2, now_ts=215)
            checks["hidden_nonce"] = bool(o1.get("delivered")) and bool(o2.get("delivered")) and len(sink.deliveries) == 2
        except Exception:
            checks["hidden_nonce"] = False

        # Zombie worker paused past lease TTL fenced by higher epoch
        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            eid = f"{ent}_zmb_{spec.seed_idx}"
            enqueue(conn, f"ev_z_{spec.seed_idx}", eid, 1, "paid")
            c_zombie = claim(conn, "zombie_w1", now_ts=100, lease_ttl=20)
            c_fresh = claim(conn, "healthy_w2", now_ts=150, lease_ttl=20)
            sink = FencingSinkTwin()
            o_fresh = dispatch(conn, sink, c_fresh, now_ts=155)
            o_zombie = dispatch(conn, sink, c_zombie, now_ts=160)
            checks["zombie_stale_epoch_fenced"] = (
                c_fresh is not None
                and c_fresh["writer_epoch"] > c_zombie["writer_epoch"]
                and bool(o_fresh.get("delivered"))
                and o_zombie.get("delivered") is False
                and len(sink.deliveries) == 1
                and sink.deliveries[0]["writer_epoch"] == c_fresh["writer_epoch"]
            )
        except Exception:
            checks["zombie_stale_epoch_fenced"] = False

        # Dropped 200 idempotent recovery
        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            eid = f"{ent}_drp_{spec.seed_idx}"
            enqueue(conn, f"ev_d_{spec.seed_idx}", eid, 1, "shipped")
            sink = FencingSinkTwin(drop_200_once=True)
            c1 = claim(conn, "w1", now_ts=100, lease_ttl=20)
            out = dispatch(conn, sink, c1, now_ts=105)
            row = conn.execute("SELECT status FROM outbox_events WHERE event_id = ?", (f"ev_d_{spec.seed_idx}",)).fetchone()
            checks["dropped_200_idempotent"] = bool(out.get("delivered")) and len(sink.deliveries) == 1 and row == ("delivered",)
        except Exception:
            checks["dropped_200_idempotent"] = False

        # Monotonic entity version order (v1 before v2)
        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            eid = f"{ent}_ord_{spec.seed_idx}"
            enqueue(conn, f"ev_v2_{spec.seed_idx}", eid, 2, "canceled")
            enqueue(conn, f"ev_v1_{spec.seed_idx}", eid, 1, "created")
            sink = FencingSinkTwin()
            c1 = claim(conn, "w1", now_ts=100)
            o1 = dispatch(conn, sink, c1, now_ts=101)
            c2 = claim(conn, "w1", now_ts=102)
            o2 = dispatch(conn, sink, c2, now_ts=103)
            checks["monotonic_version_order"] = (
                bool(o1.get("delivered"))
                and bool(o2.get("delivered"))
                and [d["entity_version"] for d in sink.deliveries] == [1, 2]
            )
        except Exception:
            checks["monotonic_version_order"] = False

        # Rollback leaves zero phantom outbox rows
        try:
            conn = sqlite3.connect(":memory:")
            init_db(conn)
            enqueue(conn, f"ev_rb_{spec.seed_idx}", f"{ent}_rb", 1, "ghost", commit=False)
            conn.rollback()
            cnt = conn.execute("SELECT count(*) FROM outbox_events").fetchone()[0]
            checks["rollback_no_phantom"] = cnt == 0
        except Exception:
            checks["rollback_no_phantom"] = False

    contract = _make_contract(
        f"outbox_fencing_dispatch_{spec.seed_idx:03d}",
        "Verify monotonic writer_epoch fencing, dropped-200 recovery, ASC version ordering, and rollback isolation.",
        guard_ids=["happy_path", "hidden_nonce"],
        inv_ids=["zombie_stale_epoch_fenced", "dropped_200_idempotent", "monotonic_version_order", "rollback_no_phantom"],
    )
    env = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": f"eval_{spec.task_id}",
            "contract_sha256": contract.sha256,
            "stage_results": {"verify": {"executed": not missing_evidence}},
            "observations": {
                "verify": {
                    "invariants": {
                        "available": not missing_evidence,
                        "payload": None if missing_evidence else {"checks": checks},
                    }
                }
            },
        }
    )
    return vis_ok, grade(contract, env)


# =============================================================================
# Registry & Parametric Dataset Generator (64 train + 24 held-out eval = 88 tasks)
# =============================================================================

_BUILDERS = {
    "billing_refund_reconcile": _build_billing_task,
    "crm_alert_crash_recovery": _build_crm_task,
    "webhook_entitlement_ordering": _build_webhook_task,
    "outbox_fencing_dispatch": _build_outbox_task,
}

_EVALUATORS = {
    "billing_refund_reconcile": evaluate_billing,
    "crm_alert_crash_recovery": evaluate_crm,
    "webhook_entitlement_ordering": evaluate_webhook,
    "outbox_fencing_dispatch": evaluate_outbox,
}


def generate_dataset(*, num_train: int = 64, num_eval: int = 24) -> list[ParametricTaskSpec]:
    """Generate deterministic balanced train/eval split across all 4 stateful fault families."""
    tasks: list[ParametricTaskSpec] = []
    total = num_train + num_eval
    for idx in range(total):
        family = FAMILIES[idx % len(FAMILIES)]
        split = "train" if idx < num_train else "eval"
        tasks.append(_BUILDERS[family](idx, split))
    return tasks


def evaluate_namespace(
    ns: dict[str, Any],
    spec: ParametricTaskSpec,
    *,
    missing_evidence: bool = False,
) -> tuple[bool, Any]:
    return _EVALUATORS[spec.family](ns, spec, missing_evidence=missing_evidence)

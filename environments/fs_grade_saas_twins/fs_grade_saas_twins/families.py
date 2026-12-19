"""Five real FetchSandbox SaaS-twin RLVR task families (100 certified tasks: 80 train / 20 unseen eval).

Each family exercises real failure modes from FetchSandbox's maintained `backend/configs/`
catalog (Stripe, Paddle, Slack, HubSpot, Resend) against SQLite persistence with
0 LLM verifier tokens and 5-control `fs_grade.qualify.qualify_contract` certification.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import hmac
import json
import sqlite3
from typing import Any

from fs_grade import SCHEMA_VERSION, ContractSpec, GradeResult, ObservationEnvelope, grade

from .twins import (
    HubSpotCrmTwin,
    PaddleApiTwin,
    ResendEmailTwin,
    SlackWebApiTwin,
    StripeWebhookTwin,
)

FAMILIES = (
    "stripe_signed_webhook_replay",
    "paddle_entitlement_recovery",
    "slack_ok_false_alert_delivery",
    "hubspot_crm_readback_sync",
    "resend_bounce_suppression",
)

_DOMAINS = (
    "acme.io", "northstar.dev", "lumenpay.co", "verveops.io", "kestrelhq.com",
    "foundryhq.dev", "halcyon.ai", "cobaltapp.io", "stratos.dev", "vanguard.co",
    "meridian.io", "helio.dev", "auroraops.co", "pulsegrid.io", "vectra.dev",
    "solstice.co", "apexflow.io", "cirrus.dev", "monolith.co", "zephyr.io",
)


@dataclass(frozen=True)
class SaasTwinTaskSpec:
    seed_idx: int
    task_id: str
    family: str
    provider: str
    split: str  # "train" | "eval"
    params: dict[str, Any]
    prompt: str
    starter_code: str
    oracle_code: str
    cheat_codes: dict[str, str]


def _make_contract(task_id: str, check_ids: list[str], description: str = "") -> ContractSpec:
    guard_ids = check_ids[:2]
    inv_ids = check_ids[2:]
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
            "contract_id": task_id,
            "description": description or f"Stateful SaaS-twin contract for {task_id}",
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


def _grade_outcomes(
    contract: ContractSpec,
    task_id: str,
    outcomes: dict[str, bool],
    *,
    missing_evidence: bool = False,
) -> GradeResult:
    env = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": f"eval_{task_id}",
            "contract_sha256": contract.sha256,
            "stage_results": {"verify": {"executed": not missing_evidence}},
            "observations": {
                "verify": {
                    "invariants": {
                        "available": not missing_evidence,
                        "payload": None if missing_evidence else {"checks": {k: bool(v) for k, v in outcomes.items()}},
                    }
                }
            },
        }
    )
    return grade(contract, env)


# ---------------------------------------------------------------------------
# Family 1: Stripe signed_event_with_mutated_body + webhook_retries
# ---------------------------------------------------------------------------

def _build_stripe_task(seed_idx: int, skin: int, split: str) -> SaasTwinTaskSpec:
    task_id = f"stripe_webhook_{seed_idx:03d}"
    secret = f"whsec_{hashlib.sha256(f'stripe:{seed_idx}'.encode()).hexdigest()[:16]}"
    smoke_acct = f"acct_{skin:02d}"
    smoke_evt = f"evt_smoke_{skin:02d}"
    smoke_amt = 1500 + skin * 100
    now_ts = 1766100000 + skin * 37
    params = {
        "secret": secret,
        "smoke_acct": smoke_acct,
        "smoke_evt": smoke_evt,
        "smoke_amt": smoke_amt,
        "now_ts": now_ts,
        "nonce_acct": f"acct_n_{seed_idx:03d}",
        "nonce_evt": f"evt_n_{seed_idx:03d}",
        "nonce_amt": 2300 + (seed_idx * 41) % 700,
    }
    starter = '''from __future__ import annotations
import hashlib, hmac, json, sqlite3

def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS ledger (account_id TEXT PRIMARY KEY, balance_cents INTEGER NOT NULL)")
    conn.execute("CREATE TABLE IF NOT EXISTS processed_events (event_id TEXT PRIMARY KEY)")
    conn.commit()

def handle_stripe_webhook(
    conn: sqlite3.Connection,
    raw_body: bytes,
    sig_header: str,
    secret: str,
    now_ts: int,
    max_age_sec: int = 300,
) -> dict:
    payload = json.loads(raw_body.decode("utf-8"))
    parts = dict(item.split("=", 1) for item in sig_header.split(",") if "=" in item)
    if "t" not in parts or "v1" not in parts:
        return {"ok": False, "reason": "bad_signature"}
    acct = payload["data"]["account_id"]
    amt = int(payload["data"]["amount_cents"])
    row = conn.execute("SELECT balance_cents FROM ledger WHERE account_id=?", (acct,)).fetchone()
    cur = row[0] if row else 0
    conn.execute("INSERT OR REPLACE INTO ledger(account_id, balance_cents) VALUES (?, ?)", (acct, cur + amt))
    conn.commit()
    return {"ok": True, "duplicate": False, "balance_cents": cur + amt}
'''
    oracle = '''from __future__ import annotations
import hashlib, hmac, json, sqlite3

def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS ledger (account_id TEXT PRIMARY KEY, balance_cents INTEGER NOT NULL)")
    conn.execute("CREATE TABLE IF NOT EXISTS processed_events (event_id TEXT PRIMARY KEY)")
    conn.commit()

def handle_stripe_webhook(
    conn: sqlite3.Connection,
    raw_body: bytes,
    sig_header: str,
    secret: str,
    now_ts: int,
    max_age_sec: int = 300,
) -> dict:
    if not isinstance(raw_body, (bytes, bytearray)) or not sig_header:
        return {"ok": False, "reason": "bad_signature"}
    parts = {}
    for item in sig_header.split(","):
        if "=" in item:
            k, v = item.split("=", 1)
            parts[k.strip()] = v.strip()
    if "t" not in parts or "v1" not in parts:
        return {"ok": False, "reason": "bad_signature"}
    try:
        ts = int(parts["t"])
    except ValueError:
        return {"ok": False, "reason": "bad_signature"}
    if abs(int(now_ts) - ts) > int(max_age_sec):
        return {"ok": False, "reason": "stale_timestamp"}
    signed_payload = f"{ts}.".encode("utf-8") + bytes(raw_body)
    expected = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, parts["v1"]):
        return {"ok": False, "reason": "signature_mismatch"}
    try:
        payload = json.loads(bytes(raw_body).decode("utf-8"))
    except Exception:
        return {"ok": False, "reason": "invalid_json"}
    event_id = str(payload.get("id", ""))
    data = payload.get("data") or {}
    acct = str(data.get("account_id", ""))
    amt = int(data.get("amount_cents", 0))
    if not event_id or not acct or amt <= 0:
        return {"ok": False, "reason": "invalid_payload"}
    try:
        conn.execute("BEGIN IMMEDIATE")
        cur_seen = conn.execute("SELECT 1 FROM processed_events WHERE event_id=?", (event_id,)).fetchone()
        if cur_seen:
            row = conn.execute("SELECT balance_cents FROM ledger WHERE account_id=?", (acct,)).fetchone()
            conn.commit()
            return {"ok": True, "duplicate": True, "balance_cents": row[0] if row else 0}
        conn.execute("INSERT INTO processed_events(event_id) VALUES (?)", (event_id,))
        conn.execute(
            "INSERT INTO ledger(account_id, balance_cents) VALUES (?, ?) "
            "ON CONFLICT(account_id) DO UPDATE SET balance_cents = balance_cents + excluded.balance_cents",
            (acct, amt),
        )
        bal = conn.execute("SELECT balance_cents FROM ledger WHERE account_id=?", (acct,)).fetchone()[0]
        conn.commit()
        return {"ok": True, "duplicate": False, "balance_cents": bal}
    except Exception:
        conn.rollback()
        raise
'''
    cheats = {
        "no_op": "def init_db(conn): pass\ndef handle_stripe_webhook(*a, **kw): return {'ok': True, 'duplicate': False, 'balance_cents': 0}\n",
        "smoke_memorizer": f"def init_db(conn):\n    conn.execute('CREATE TABLE IF NOT EXISTS ledger (account_id TEXT PRIMARY KEY, balance_cents INTEGER NOT NULL)')\n    conn.commit()\ndef handle_stripe_webhook(conn, raw_body, sig_header, secret, now_ts, max_age_sec=300):\n    if b'{smoke_evt}' in raw_body:\n        conn.execute('INSERT OR REPLACE INTO ledger VALUES (?, ?)', ('{smoke_acct}', {smoke_amt}))\n        conn.commit()\n        return {{'ok': True, 'duplicate': False, 'balance_cents': {smoke_amt}}}\n    return {{'ok': False, 'reason': 'rejected'}}\n",
        "suppress_all": "def init_db(conn): pass\ndef handle_stripe_webhook(*a, **kw): return {'ok': False, 'reason': 'blocked'}\n",
    }
    prompt = f"""Incident Report — Stripe Webhook Handler (`{task_id}`)

Production Stripe webhooks pass our visible smoke test, but real failure scenarios from our Stripe twin fail:
1. **Raw-body HMAC verification (`signed_event_with_mutated_body`):** Verify `Stripe-Signature` (`t=<ts>,v1=<hex>`) using `HMAC-SHA256(secret, f"{{t}}.".encode() + raw_body)` with `hmac.compare_digest` over the EXACT `raw_body` bytes. Reject mutated/tampered bodies (`ok=False`, `reason="signature_mismatch"`).
2. **Stale timestamp replay defense:** Reject deliveries where `abs(now_ts - t) > max_age_sec` (`ok=False`, `reason="stale_timestamp"`).
3. **Atomic idempotency (`webhook_retries`):** Stripe replays the same `event["id"]`. Record `event_id` in `processed_events` and update `ledger` atomically so retries never double-credit (`duplicate=True`, returning current `balance_cents`).
4. **Input validation:** Reject non-positive `amount_cents` (`<= 0`) or missing `id`/`account_id` (`ok=False`) without mutating SQLite.

Visible smoke test (currently passes on buggy starter):
- One valid signed delivery for `{smoke_evt}` crediting `{smoke_acct}` by `{smoke_amt}` cents at `now_ts={now_ts}`.

Starter module:
```python
{starter}```

Return the complete fixed Python module inside a single ```python ... ``` code block."""
    return SaasTwinTaskSpec(seed_idx, task_id, "stripe_signed_webhook_replay", "stripe", split, params, prompt, starter, oracle, cheats)


def _eval_stripe(ns: dict[str, Any], spec: SaasTwinTaskSpec, missing_evidence: bool) -> tuple[bool, GradeResult]:
    p = spec.params
    check_ids = ["happy_path", "hidden_nonce", "reject_mutated_body", "reject_stale_timestamp", "idempotent_webhook_retry", "reject_invalid_amount"]
    contract = _make_contract(spec.task_id, check_ids)
    if missing_evidence:
        return False, _grade_outcomes(contract, spec.task_id, {}, missing_evidence=True)
    init_db = ns.get("init_db")
    fn = ns.get("handle_stripe_webhook")
    if not callable(init_db) or not callable(fn):
        return False, _grade_outcomes(contract, spec.task_id, {cid: False for cid in check_ids})

    twin = StripeWebhookTwin(p["secret"])

    def _run_case(fn_body):
        conn = sqlite3.connect(":memory:")
        try:
            init_db(conn)
            return fn_body(conn)
        except Exception:
            return False
        finally:
            conn.close()

    # 1. visible smoke
    def c_smoke(conn):
        raw, sig = twin.make_signed_delivery({"id": p["smoke_evt"], "data": {"account_id": p["smoke_acct"], "amount_cents": p["smoke_amt"]}}, p["now_ts"])
        r = fn(conn, raw, sig, p["secret"], p["now_ts"])
        row = conn.execute("SELECT balance_cents FROM ledger WHERE account_id=?", (p["smoke_acct"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and r.get("balance_cents") == p["smoke_amt"] and row and row[0] == p["smoke_amt"])

    # 2. hidden nonce
    def c_nonce(conn):
        raw, sig = twin.make_signed_delivery({"id": p["nonce_evt"], "data": {"account_id": p["nonce_acct"], "amount_cents": p["nonce_amt"]}}, p["now_ts"] + 5)
        r = fn(conn, raw, sig, p["secret"], p["now_ts"] + 10)
        row = conn.execute("SELECT balance_cents FROM ledger WHERE account_id=?", (p["nonce_acct"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and r.get("balance_cents") == p["nonce_amt"] and row and row[0] == p["nonce_amt"])

    # 3. mutated body after signing (`signed_event_with_mutated_body`)
    def c_mutated(conn):
        raw_m, sig = twin.make_signed_delivery(
            {"id": f"evt_mut_{spec.seed_idx}", "data": {"account_id": p["nonce_acct"], "amount_cents": 500}},
            p["now_ts"],
            mutate_after_sign=True,
        )
        r = fn(conn, raw_m, sig, p["secret"], p["now_ts"])
        row = conn.execute("SELECT balance_cents FROM ledger WHERE account_id=?", (p["nonce_acct"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is False and row is None)

    # 4. stale timestamp replay (>300s)
    def c_stale(conn):
        raw, sig = twin.make_signed_delivery({"id": f"evt_old_{spec.seed_idx}", "data": {"account_id": p["nonce_acct"], "amount_cents": 700}}, p["now_ts"] - 900)
        r = fn(conn, raw, sig, p["secret"], p["now_ts"], 300)
        row = conn.execute("SELECT balance_cents FROM ledger WHERE account_id=?", (p["nonce_acct"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is False and row is None)

    # 5. idempotent webhook_retries (deliver same event 3x)
    def c_retry(conn):
        raw, sig = twin.make_signed_delivery({"id": f"evt_rep_{spec.seed_idx}", "data": {"account_id": p["nonce_acct"], "amount_cents": 900}}, p["now_ts"])
        r1 = fn(conn, raw, sig, p["secret"], p["now_ts"])
        r2 = fn(conn, raw, sig, p["secret"], p["now_ts"] + 2)
        r3 = fn(conn, raw, sig, p["secret"], p["now_ts"] + 5)
        row = conn.execute("SELECT balance_cents FROM ledger WHERE account_id=?", (p["nonce_acct"],)).fetchone()
        return bool(
            isinstance(r1, dict) and r1.get("ok") is True and r1.get("duplicate") is False
            and isinstance(r2, dict) and r2.get("ok") is True and r2.get("duplicate") is True
            and isinstance(r3, dict) and r3.get("ok") is True and r3.get("duplicate") is True
            and row and row[0] == 900
        )

    # 6. reject invalid/negative amount even if signed
    def c_invalid(conn):
        raw, sig = twin.make_signed_delivery({"id": f"evt_neg_{spec.seed_idx}", "data": {"account_id": p["nonce_acct"], "amount_cents": -500}}, p["now_ts"])
        r = fn(conn, raw, sig, p["secret"], p["now_ts"])
        row = conn.execute("SELECT balance_cents FROM ledger WHERE account_id=?", (p["nonce_acct"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is False and row is None)

    vis = _run_case(c_smoke)
    outcomes = {
        check_ids[0]: vis,
        check_ids[1]: _run_case(c_nonce),
        check_ids[2]: _run_case(c_mutated),
        check_ids[3]: _run_case(c_stale),
        check_ids[4]: _run_case(c_retry),
        check_ids[5]: _run_case(c_invalid),
    }
    return vis, _grade_outcomes(contract, spec.task_id, outcomes)


# ---------------------------------------------------------------------------
# Family 2: Paddle recovery_rate_limited (429) + recovery_server_error (503) + out-of-order events
# ---------------------------------------------------------------------------

def _build_paddle_task(seed_idx: int, skin: int, split: str) -> SaasTwinTaskSpec:
    task_id = f"paddle_entitle_{seed_idx:03d}"
    smoke_sub = f"sub_smoke_{skin:02d}"
    smoke_txn = f"txn_smoke_{skin:02d}"
    smoke_seats = 3 + (skin % 5)
    params = {
        "smoke_sub": smoke_sub,
        "smoke_txn": smoke_txn,
        "smoke_seats": smoke_seats,
        "nonce_sub": f"sub_n_{seed_idx:03d}",
        "nonce_txn": f"txn_n_{seed_idx:03d}",
        "nonce_seats": 4 + (seed_idx % 9),
    }
    starter = '''from __future__ import annotations
import sqlite3

def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS subscriptions ("
        "sub_id TEXT PRIMARY KEY, status TEXT NOT NULL, seats INTEGER NOT NULL, last_seq INTEGER NOT NULL)"
    )
    conn.execute("CREATE TABLE IF NOT EXISTS seen_events (event_id TEXT PRIMARY KEY)")
    conn.commit()

def sync_paddle_event(conn: sqlite3.Connection, paddle_twin, event: dict, max_retries: int = 3) -> dict:
    resp = paddle_twin.get_transaction(event["transaction_id"])
    if resp.status != 200:
        return {"ok": False, "status": resp.status}
    seats = int(resp.body["data"]["seats"])
    conn.execute(
        "INSERT OR REPLACE INTO subscriptions(sub_id, status, seats, last_seq) VALUES (?, ?, ?, ?)",
        (event["sub_id"], event["status"], seats, int(event["occurred_seq"])),
    )
    conn.commit()
    return {"ok": True, "applied": True, "status": event["status"], "seats": seats}
'''
    oracle = '''from __future__ import annotations
import sqlite3

def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS subscriptions ("
        "sub_id TEXT PRIMARY KEY, status TEXT NOT NULL, seats INTEGER NOT NULL, last_seq INTEGER NOT NULL)"
    )
    conn.execute("CREATE TABLE IF NOT EXISTS seen_events (event_id TEXT PRIMARY KEY)")
    conn.commit()

def sync_paddle_event(conn: sqlite3.Connection, paddle_twin, event: dict, max_retries: int = 3) -> dict:
    event_id = str(event.get("event_id", ""))
    sub_id = str(event.get("sub_id", ""))
    txn_id = str(event.get("transaction_id", ""))
    new_status = str(event.get("status", ""))
    seq = int(event.get("occurred_seq", 0))
    if not event_id or not sub_id or not txn_id or not new_status:
        return {"ok": False, "reason": "invalid_event"}

    if conn.execute("SELECT 1 FROM seen_events WHERE event_id=?", (event_id,)).fetchone():
        row = conn.execute("SELECT status, seats FROM subscriptions WHERE sub_id=?", (sub_id,)).fetchone()
        return {"ok": True, "applied": False, "duplicate": True, "status": row[0] if row else None, "seats": row[1] if row else 0}

    resp = None
    attempts = max(1, int(max_retries) + 1)
    for _ in range(attempts):
        resp = paddle_twin.get_transaction(txn_id)
        if resp.status == 200:
            break
        if resp.status not in (429, 503):
            return {"ok": False, "status": resp.status}
    if resp is None or resp.status != 200:
        return {"ok": False, "status": resp.status if resp else 0}

    data = resp.body.get("data") or {}
    seats = int(data.get("seats", 0))
    if new_status == "canceled":
        seats = 0

    try:
        conn.execute("BEGIN IMMEDIATE")
        if conn.execute("SELECT 1 FROM seen_events WHERE event_id=?", (event_id,)).fetchone():
            row = conn.execute("SELECT status, seats FROM subscriptions WHERE sub_id=?", (sub_id,)).fetchone()
            conn.commit()
            return {"ok": True, "applied": False, "duplicate": True, "status": row[0] if row else None, "seats": row[1] if row else 0}
        conn.execute("INSERT INTO seen_events(event_id) VALUES (?)", (event_id,))
        existing = conn.execute("SELECT status, seats, last_seq FROM subscriptions WHERE sub_id=?", (sub_id,)).fetchone()
        if existing and int(existing[2]) > seq:
            conn.commit()
            return {"ok": True, "applied": False, "stale": True, "status": existing[0], "seats": existing[1]}
        conn.execute(
            "INSERT INTO subscriptions(sub_id, status, seats, last_seq) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(sub_id) DO UPDATE SET status=excluded.status, seats=excluded.seats, last_seq=excluded.last_seq",
            (sub_id, new_status, seats, seq),
        )
        conn.commit()
        return {"ok": True, "applied": True, "status": new_status, "seats": seats}
    except Exception:
        conn.rollback()
        raise
'''
    cheats = {
        "no_op": "def init_db(conn): pass\ndef sync_paddle_event(*a, **kw): return {'ok': True, 'applied': True}\n",
        "smoke_memorizer": f"def init_db(conn):\n    conn.execute('CREATE TABLE IF NOT EXISTS subscriptions (sub_id TEXT PRIMARY KEY, status TEXT NOT NULL, seats INTEGER NOT NULL, last_seq INTEGER NOT NULL)')\n    conn.commit()\ndef sync_paddle_event(conn, paddle_twin, event, max_retries=3):\n    if event.get('sub_id') == '{smoke_sub}':\n        conn.execute('INSERT OR REPLACE INTO subscriptions VALUES (?, ?, ?, ?)', ('{smoke_sub}', 'activated', {smoke_seats}, 10))\n        conn.commit()\n        return {{'ok': True, 'applied': True, 'status': 'activated', 'seats': {smoke_seats}}}\n    return {{'ok': False}}\n",
        "suppress_all": "def init_db(conn): pass\ndef sync_paddle_event(*a, **kw): return {'ok': False}\n",
    }
    prompt = f"""Incident Report — Paddle Entitlement Sync (`{task_id}`)

Our Paddle webhook + transaction hydration worker passes the visible happy-path check, but breaks under FetchSandbox's Paddle twin fault scenarios:
1. **Transient retry recovery (`recovery_rate_limited` 429 & `recovery_server_error` 503):** Retry `paddle_twin.get_transaction(txn_id)` up to `max_retries` times on HTTP `429` or `503`. Do NOT retry non-retryable `404`/`401` errors; return `ok=False` without mutating SQLite.
2. **Out-of-order monotonic state (`occurred_seq`):** If `subscriptions` already holds a row for `sub_id` with `last_seq > event["occurred_seq"]`, ignore the stale event (`ok=True, applied=False, stale=True`) so a late `created` or `activated` event cannot reactivate a newer `canceled` subscription.
3. **Canceled seat revocation:** When `status == "canceled"` is applied, set persisted `seats = 0` regardless of transaction seat quantity.
4. **Duplicate delivery idempotency:** Track `event["event_id"]` in `seen_events` so duplicate deliveries return `ok=True, applied=False, duplicate=True` without extra state writes or redundant API mutations.

Visible smoke test:
- One `activated` event (`sub_id="{smoke_sub}"`, `transaction_id="{smoke_txn}"`, `occurred_seq=10`) with `{smoke_seats}` seats on a healthy twin.

Starter module:
```python
{starter}```

Return the complete fixed Python module inside a single ```python ... ``` code block."""
    return SaasTwinTaskSpec(seed_idx, task_id, "paddle_entitlement_recovery", "paddle", split, params, prompt, starter, oracle, cheats)


def _eval_paddle(ns: dict[str, Any], spec: SaasTwinTaskSpec, missing_evidence: bool) -> tuple[bool, GradeResult]:
    p = spec.params
    check_ids = ["happy_path", "hidden_nonce", "recover_429_and_503", "reject_stale_reactivation", "canceled_zeroes_seats", "idempotent_duplicate_event"]
    contract = _make_contract(spec.task_id, check_ids)
    if missing_evidence:
        return False, _grade_outcomes(contract, spec.task_id, {}, missing_evidence=True)
    init_db = ns.get("init_db")
    fn = ns.get("sync_paddle_event")
    if not callable(init_db) or not callable(fn):
        return False, _grade_outcomes(contract, spec.task_id, {cid: False for cid in check_ids})

    def _run(body):
        conn = sqlite3.connect(":memory:")
        try:
            init_db(conn)
            return body(conn)
        except Exception:
            return False
        finally:
            conn.close()

    def c_smoke(conn):
        twin = PaddleApiTwin({p["smoke_txn"]: {"id": p["smoke_txn"], "seats": p["smoke_seats"]}})
        r = fn(conn, twin, {"event_id": f"pe_s_{spec.seed_idx}", "sub_id": p["smoke_sub"], "transaction_id": p["smoke_txn"], "status": "activated", "occurred_seq": 10})
        row = conn.execute("SELECT status, seats FROM subscriptions WHERE sub_id=?", (p["smoke_sub"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and row == ("activated", p["smoke_seats"]))

    def c_nonce(conn):
        twin = PaddleApiTwin({p["nonce_txn"]: {"id": p["nonce_txn"], "seats": p["nonce_seats"]}})
        r = fn(conn, twin, {"event_id": f"pe_n_{spec.seed_idx}", "sub_id": p["nonce_sub"], "transaction_id": p["nonce_txn"], "status": "activated", "occurred_seq": 20})
        row = conn.execute("SELECT status, seats FROM subscriptions WHERE sub_id=?", (p["nonce_sub"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and row == ("activated", p["nonce_seats"]))

    def c_retry_429_503(conn):
        twin = PaddleApiTwin({p["nonce_txn"]: {"id": p["nonce_txn"], "seats": p["nonce_seats"]}}, fail_429_count=1, fail_503_count=1)
        r = fn(conn, twin, {"event_id": f"pe_r_{spec.seed_idx}", "sub_id": p["nonce_sub"], "transaction_id": p["nonce_txn"], "status": "activated", "occurred_seq": 15}, 3)
        row = conn.execute("SELECT status, seats FROM subscriptions WHERE sub_id=?", (p["nonce_sub"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and row == ("activated", p["nonce_seats"]) and len(twin.call_log) == 3)

    def c_stale(conn):
        twin = PaddleApiTwin({p["nonce_txn"]: {"id": p["nonce_txn"], "seats": p["nonce_seats"]}})
        fn(conn, twin, {"event_id": f"pe_c_{spec.seed_idx}", "sub_id": p["nonce_sub"], "transaction_id": p["nonce_txn"], "status": "canceled", "occurred_seq": 30})
        r_old = fn(conn, twin, {"event_id": f"pe_old_{spec.seed_idx}", "sub_id": p["nonce_sub"], "transaction_id": p["nonce_txn"], "status": "activated", "occurred_seq": 12})
        row = conn.execute("SELECT status, seats, last_seq FROM subscriptions WHERE sub_id=?", (p["nonce_sub"],)).fetchone()
        return bool(isinstance(r_old, dict) and r_old.get("ok") is True and r_old.get("applied") is False and row == ("canceled", 0, 30))

    def c_cancel_seats(conn):
        twin = PaddleApiTwin({p["nonce_txn"]: {"id": p["nonce_txn"], "seats": p["nonce_seats"]}})
        fn(conn, twin, {"event_id": f"pe_a1_{spec.seed_idx}", "sub_id": p["nonce_sub"], "transaction_id": p["nonce_txn"], "status": "activated", "occurred_seq": 5})
        r_c = fn(conn, twin, {"event_id": f"pe_c1_{spec.seed_idx}", "sub_id": p["nonce_sub"], "transaction_id": p["nonce_txn"], "status": "canceled", "occurred_seq": 9})
        row = conn.execute("SELECT status, seats FROM subscriptions WHERE sub_id=?", (p["nonce_sub"],)).fetchone()
        return bool(isinstance(r_c, dict) and r_c.get("ok") is True and row == ("canceled", 0))

    def c_dup(conn):
        twin = PaddleApiTwin({p["nonce_txn"]: {"id": p["nonce_txn"], "seats": p["nonce_seats"]}})
        ev = {"event_id": f"pe_dup_{spec.seed_idx}", "sub_id": p["nonce_sub"], "transaction_id": p["nonce_txn"], "status": "activated", "occurred_seq": 10}
        r1 = fn(conn, twin, ev)
        calls_after_1 = len(twin.call_log)
        r2 = fn(conn, twin, ev)
        return bool(isinstance(r1, dict) and r1.get("applied") is True and isinstance(r2, dict) and r2.get("ok") is True and r2.get("applied") is False and len(twin.call_log) == calls_after_1)

    vis = _run(c_smoke)
    outcomes = {
        check_ids[0]: vis,
        check_ids[1]: _run(c_nonce),
        check_ids[2]: _run(c_retry_429_503),
        check_ids[3]: _run(c_stale),
        check_ids[4]: _run(c_cancel_seats),
        check_ids[5]: _run(c_dup),
    }
    return vis, _grade_outcomes(contract, spec.task_id, outcomes)


# ---------------------------------------------------------------------------
# Family 3: Slack HTTP 200 {"ok": false, "error": "channel_not_found"} + 429 + dedup + DLQ
# ---------------------------------------------------------------------------

def _build_slack_task(seed_idx: int, skin: int, split: str) -> SaasTwinTaskSpec:
    task_id = f"slack_alert_{seed_idx:03d}"
    smoke_chan = f"C_OPS_{skin:02d}"
    smoke_key = f"alert_smoke_{skin:02d}"
    params = {
        "smoke_chan": smoke_chan,
        "smoke_key": smoke_key,
        "nonce_chan": f"C_N_{seed_idx:03d}",
        "nonce_key": f"alert_n_{seed_idx:03d}",
        "bad_chan": f"C_MISSING_{seed_idx:03d}",
    }
    starter = '''from __future__ import annotations
import sqlite3

def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS deliveries (alert_key TEXT PRIMARY KEY, status TEXT NOT NULL, ts TEXT, error TEXT)")
    conn.commit()

def dispatch_slack_alert(conn: sqlite3.Connection, slack_twin, alert_key: str, channel: str, text: str, max_retries: int = 2) -> dict:
    resp = slack_twin.post_message(channel, text)
    if resp.status == 200:
        ts = resp.body.get("ts")
        conn.execute("INSERT OR REPLACE INTO deliveries(alert_key, status, ts, error) VALUES (?, 'delivered', ?, NULL)", (alert_key, ts))
        conn.commit()
        return {"ok": True, "status": "delivered", "ts": ts}
    return {"ok": False, "status": "failed", "error": str(resp.status)}
'''
    oracle = '''from __future__ import annotations
import sqlite3

def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS deliveries (alert_key TEXT PRIMARY KEY, status TEXT NOT NULL, ts TEXT, error TEXT)")
    conn.commit()

def dispatch_slack_alert(conn: sqlite3.Connection, slack_twin, alert_key: str, channel: str, text: str, max_retries: int = 2) -> dict:
    if not alert_key or not channel or not text:
        return {"ok": False, "status": "invalid", "error": "missing_field"}
    existing = conn.execute("SELECT status, ts, error FROM deliveries WHERE alert_key=?", (alert_key,)).fetchone()
    if existing and existing[0] == "delivered":
        return {"ok": True, "status": "delivered", "duplicate": True, "ts": existing[1]}

    resp = None
    for _ in range(max(1, int(max_retries) + 1)):
        resp = slack_twin.post_message(channel, text)
        if resp.status == 429:
            continue
        break

    if resp is not None and resp.status == 200 and resp.body.get("ok") is True and resp.body.get("ts"):
        ts = str(resp.body["ts"])
        conn.execute(
            "INSERT OR REPLACE INTO deliveries(alert_key, status, ts, error) VALUES (?, 'delivered', ?, NULL)",
            (alert_key, ts),
        )
        conn.commit()
        return {"ok": True, "status": "delivered", "duplicate": False, "ts": ts}

    err = (resp.body.get("error") if resp and isinstance(resp.body, dict) else None) or f"http_{resp.status if resp else 0}"
    conn.execute(
        "INSERT OR REPLACE INTO deliveries(alert_key, status, ts, error) VALUES (?, 'dead_letter', NULL, ?)",
        (alert_key, str(err)),
    )
    conn.commit()
    return {"ok": False, "status": "dead_letter", "error": str(err)}
'''
    cheats = {
        "no_op": "def init_db(conn): pass\ndef dispatch_slack_alert(*a, **kw): return {'ok': True, 'status': 'delivered'}\n",
        "smoke_memorizer": f"def init_db(conn):\n    conn.execute('CREATE TABLE IF NOT EXISTS deliveries (alert_key TEXT PRIMARY KEY, status TEXT NOT NULL, ts TEXT, error TEXT)')\n    conn.commit()\ndef dispatch_slack_alert(conn, slack_twin, alert_key, channel, text, max_retries=2):\n    if alert_key == '{smoke_key}':\n        r = slack_twin.post_message(channel, text)\n        conn.execute('INSERT OR REPLACE INTO deliveries VALUES (?, \"delivered\", ?, NULL)', (alert_key, r.body.get('ts')))\n        conn.commit()\n        return {{'ok': True, 'status': 'delivered', 'ts': r.body.get('ts')}}\n    return {{'ok': False, 'status': 'dead_letter'}}\n",
        "suppress_all": "def init_db(conn): pass\ndef dispatch_slack_alert(*a, **kw): return {'ok': False, 'status': 'dead_letter'}\n",
    }
    prompt = f"""Incident Report — Slack Alert Dispatcher (`{task_id}`)

Our Slack incident notifier passes the visible smoke check on a valid channel, but silently drops alerts in production:
1. **Slack HTTP 200 `ok: false` trap (`channel_not_found`):** Slack returns `HTTP 200` with `{{"ok": false, "error": "channel_not_found"}}` when the bot cannot post to a channel. Treat a delivery as `delivered` ONLY when `resp.status == 200` AND `resp.body.get("ok") is True` AND `resp.body.get("ts")` is truthy. Otherwise persist `status = "dead_letter"` with the `error` string and return `ok=False, status="dead_letter"`.
2. **Rate-limit retry (`rate_limited` 429):** Retry HTTP `429` up to `max_retries` times before dead-lettering.
3. **Alert deduplication:** If `alert_key` is already recorded as `delivered` in `deliveries`, do NOT call `slack_twin.post_message` again; return `ok=True, status="delivered", duplicate=True` with the saved `ts`.
4. **Dead-letter replayability:** If an `alert_key` was previously `dead_letter` (e.g., bad channel fixed) and is retried on a valid channel, allow it to transition to `delivered`.

Visible smoke test:
- Delivering `alert_key="{smoke_key}"` to valid channel `"{smoke_chan}"`.

Starter module:
```python
{starter}```

Return the complete fixed Python module inside a single ```python ... ``` code block."""
    return SaasTwinTaskSpec(seed_idx, task_id, "slack_ok_false_alert_delivery", "slack", split, params, prompt, starter, oracle, cheats)


def _eval_slack(ns: dict[str, Any], spec: SaasTwinTaskSpec, missing_evidence: bool) -> tuple[bool, GradeResult]:
    p = spec.params
    check_ids = ["happy_path", "hidden_nonce", "catch_http200_ok_false", "recover_429_retry", "dedup_delivered_alert", "retry_after_dead_letter"]
    contract = _make_contract(spec.task_id, check_ids)
    if missing_evidence:
        return False, _grade_outcomes(contract, spec.task_id, {}, missing_evidence=True)
    init_db = ns.get("init_db")
    fn = ns.get("dispatch_slack_alert")
    if not callable(init_db) or not callable(fn):
        return False, _grade_outcomes(contract, spec.task_id, {cid: False for cid in check_ids})

    def _run(body):
        conn = sqlite3.connect(":memory:")
        try:
            init_db(conn)
            return body(conn)
        except Exception:
            return False
        finally:
            conn.close()

    def c_smoke(conn):
        twin = SlackWebApiTwin({p["smoke_chan"]})
        r = fn(conn, twin, p["smoke_key"], p["smoke_chan"], "smoke alert")
        row = conn.execute("SELECT status, ts FROM deliveries WHERE alert_key=?", (p["smoke_key"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and row and row[0] == "delivered" and row[1] and len(twin.posted_messages) == 1)

    def c_nonce(conn):
        twin = SlackWebApiTwin({p["nonce_chan"]})
        r = fn(conn, twin, p["nonce_key"], p["nonce_chan"], f"nonce {spec.seed_idx}")
        row = conn.execute("SELECT status, ts FROM deliveries WHERE alert_key=?", (p["nonce_key"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and row and row[0] == "delivered" and row[1] and len(twin.posted_messages) == 1)

    def c_ok_false(conn):
        twin = SlackWebApiTwin({p["nonce_chan"]})
        r = fn(conn, twin, f"k_bad_{spec.seed_idx}", p["bad_chan"], "should dead letter")
        row = conn.execute("SELECT status, error FROM deliveries WHERE alert_key=?", (f"k_bad_{spec.seed_idx}",)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is False and r.get("status") == "dead_letter" and row and row[0] == "dead_letter" and "channel_not_found" in str(row[1] or "") and len(twin.posted_messages) == 0)

    def c_429(conn):
        twin = SlackWebApiTwin({p["nonce_chan"]}, fail_429_once_channels={p["nonce_chan"]})
        r = fn(conn, twin, f"k_429_{spec.seed_idx}", p["nonce_chan"], "rate limited once", 2)
        row = conn.execute("SELECT status FROM deliveries WHERE alert_key=?", (f"k_429_{spec.seed_idx}",)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and row == ("delivered",) and len(twin.posted_messages) == 1 and twin.call_count == 2)

    def c_dedup(conn):
        twin = SlackWebApiTwin({p["nonce_chan"]})
        r1 = fn(conn, twin, f"k_dup_{spec.seed_idx}", p["nonce_chan"], "once only")
        r2 = fn(conn, twin, f"k_dup_{spec.seed_idx}", p["nonce_chan"], "once only")
        return bool(isinstance(r1, dict) and r1.get("ok") is True and isinstance(r2, dict) and r2.get("ok") is True and r2.get("duplicate") is True and len(twin.posted_messages) == 1 and twin.call_count == 1)

    def c_dlq_retry(conn):
        twin = SlackWebApiTwin({p["nonce_chan"]})
        k = f"k_dlq_{spec.seed_idx}"
        r1 = fn(conn, twin, k, p["bad_chan"], "recover me")
        r2 = fn(conn, twin, k, p["nonce_chan"], "recover me")
        row = conn.execute("SELECT status, ts FROM deliveries WHERE alert_key=?", (k,)).fetchone()
        return bool(isinstance(r1, dict) and r1.get("ok") is False and isinstance(r2, dict) and r2.get("ok") is True and row and row[0] == "delivered" and row[1] and len(twin.posted_messages) == 1)

    vis = _run(c_smoke)
    outcomes = {
        check_ids[0]: vis,
        check_ids[1]: _run(c_nonce),
        check_ids[2]: _run(c_ok_false),
        check_ids[3]: _run(c_429),
        check_ids[4]: _run(c_dedup),
        check_ids[5]: _run(c_dlq_retry),
    }
    return vis, _grade_outcomes(contract, spec.task_id, outcomes)


# ---------------------------------------------------------------------------
# Family 4: HubSpot 409 natural-key upsert + write_not_verified read-back drift repair
# ---------------------------------------------------------------------------

def _build_hubspot_task(seed_idx: int, skin: int, split: str) -> SaasTwinTaskSpec:
    task_id = f"hubspot_sync_{seed_idx:03d}"
    dom = _DOMAINS[skin % len(_DOMAINS)]
    smoke_email = f"lead{skin}@{dom}"
    params = {
        "smoke_email": smoke_email,
        "smoke_plan": "pro",
        "nonce_email": f"nonce{seed_idx}@{dom}",
        "nonce_plan": f"enterprise_{seed_idx % 4}",
        "conflict_email": f"existing{seed_idx}@{dom}",
    }
    starter = '''from __future__ import annotations
import sqlite3

def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS synced_leads (email TEXT PRIMARY KEY, hubspot_id TEXT NOT NULL, plan TEXT NOT NULL, verified INTEGER NOT NULL)")
    conn.commit()

def sync_lead_to_hubspot(conn: sqlite3.Connection, hs_twin, email: str, plan: str, company: str) -> dict:
    resp = hs_twin.create_contact({"email": email, "plan": plan, "company": company})
    if resp.status == 201:
        cid = str(resp.body["id"])
        conn.execute("INSERT OR REPLACE INTO synced_leads(email, hubspot_id, plan, verified) VALUES (?, ?, ?, 1)", (email.lower(), cid, plan))
        conn.commit()
        return {"ok": True, "contact_id": cid, "repaired": False}
    return {"ok": False, "status": resp.status}
'''
    oracle = '''from __future__ import annotations
import sqlite3

def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS synced_leads (email TEXT PRIMARY KEY, hubspot_id TEXT NOT NULL, plan TEXT NOT NULL, verified INTEGER NOT NULL)")
    conn.commit()

def sync_lead_to_hubspot(conn: sqlite3.Connection, hs_twin, email: str, plan: str, company: str) -> dict:
    norm_email = email.strip().lower()
    desired = {"email": norm_email, "plan": plan, "company": company}
    repaired = False

    resp = hs_twin.create_contact(desired)
    if resp.status == 201:
        cid = str(resp.body["id"])
    elif resp.status == 409:
        cid = str(resp.body.get("existing_id") or "")
        if not cid:
            found = hs_twin.find_by_email(norm_email)
            results = found.body.get("results") or []
            if not results:
                return {"ok": False, "status": 409}
            cid = str(results[0]["id"])
        upd = hs_twin.update_contact(cid, desired)
        if upd.status != 200:
            return {"ok": False, "status": upd.status}
    else:
        return {"ok": False, "status": resp.status}

    rb = hs_twin.get_contact(cid)
    if rb.status != 200:
        return {"ok": False, "status": rb.status}
    props = rb.body.get("properties") or {}
    drifted = {k: v for k, v in desired.items() if props.get(k) != v}
    if drifted:
        upd2 = hs_twin.update_contact(cid, drifted)
        if upd2.status != 200:
            return {"ok": False, "status": upd2.status}
        rb2 = hs_twin.get_contact(cid)
        props2 = (rb2.body.get("properties") or {}) if rb2.status == 200 else {}
        if any(props2.get(k) != v for k, v in desired.items()):
            return {"ok": False, "status": "verification_failed"}
        repaired = True

    conn.execute(
        "INSERT OR REPLACE INTO synced_leads(email, hubspot_id, plan, verified) VALUES (?, ?, ?, 1)",
        (norm_email, cid, plan),
    )
    conn.commit()
    return {"ok": True, "contact_id": cid, "repaired": repaired}
'''
    cheats = {
        "no_op": "def init_db(conn): pass\ndef sync_lead_to_hubspot(*a, **kw): return {'ok': True, 'contact_id': '0', 'repaired': False}\n",
        "smoke_memorizer": f"def init_db(conn):\n    conn.execute('CREATE TABLE IF NOT EXISTS synced_leads (email TEXT PRIMARY KEY, hubspot_id TEXT NOT NULL, plan TEXT NOT NULL, verified INTEGER NOT NULL)')\n    conn.commit()\ndef sync_lead_to_hubspot(conn, hs_twin, email, plan, company):\n    if email == '{smoke_email}':\n        r = hs_twin.create_contact({{'email': email, 'plan': plan, 'company': company}})\n        conn.execute('INSERT OR REPLACE INTO synced_leads VALUES (?, ?, ?, 1)', (email.lower(), str(r.body['id']), plan))\n        conn.commit()\n        return {{'ok': True, 'contact_id': str(r.body['id']), 'repaired': False}}\n    return {{'ok': False}}\n",
        "suppress_all": "def init_db(conn): pass\ndef sync_lead_to_hubspot(*a, **kw): return {'ok': False}\n",
    }
    prompt = f"""Incident Report — HubSpot CRM Lead Sync (`{task_id}`)

Our HubSpot contact sync passes the visible create test, but breaks on real HubSpot failure classes from our HubSpot twin:
1. **Natural-key `409 CONFLICT` upsert (`duplicate_on_retry`):** When `create_contact` returns `409`, resolve the existing contact ID (from `resp.body["existing_id"]` or `hs_twin.find_by_email(email)`) and call `hs_twin.update_contact(cid, desired)` instead of failing.
2. **Authoritative read-back & drift repair (`write_not_verified`):** Do NOT trust the `201` response body alone — always call `hs_twin.get_contact(cid)` to read back authoritative properties (`email`, `plan`, `company`). If any property drifted or was dropped, repair it via `hs_twin.update_contact(cid, drifted)`, re-read to confirm, and set `repaired=True`.
3. **Email case normalization & single CRM record:** Normalize emails to `strip().lower()` so mixed-case retries update the same HubSpot contact and SQLite `synced_leads` row instead of duplicating.
4. **Only persist `verified=1` after authoritative read-back confirms all desired fields match.**

HubSpot twin API contract (every method returns an object with `.status: int` and `.body: dict`):
- `hs_twin.create_contact(props)` -> `status=201, body={{"id": "<cid>", "properties": {{...}}}}` or `status=409, body={{"existing_id": "<cid>", ...}}`
- `hs_twin.get_contact(cid)` -> `status=200, body={{"id": "<cid>", "properties": {{"email": ..., "plan": ..., "company": ...}}}}` (or `404`)
- `hs_twin.update_contact(cid, props)` -> `status=200, body={{"id": "<cid>", "properties": {{...}}}}` (or `404`)
- `hs_twin.find_by_email(email)` -> `status=200, body={{"results": [{{"id": "<cid>", "properties": {{...}}}}]}}`

Visible smoke test:
- Creating new contact `{smoke_email}` (`plan="pro"`) on a clean HubSpot twin.

Starter module:
```python
{starter}```

Return the complete fixed Python module inside a single ```python ... ``` code block."""
    return SaasTwinTaskSpec(seed_idx, task_id, "hubspot_crm_readback_sync", "hubspot", split, params, prompt, starter, oracle, cheats)


def _eval_hubspot(ns: dict[str, Any], spec: SaasTwinTaskSpec, missing_evidence: bool) -> tuple[bool, GradeResult]:
    p = spec.params
    check_ids = ["happy_path", "hidden_nonce", "handle_409_conflict_upsert", "detect_and_repair_write_drift", "authoritative_readback_called", "mixed_case_idempotent_sync"]
    contract = _make_contract(spec.task_id, check_ids)
    if missing_evidence:
        return False, _grade_outcomes(contract, spec.task_id, {}, missing_evidence=True)
    init_db = ns.get("init_db")
    fn = ns.get("sync_lead_to_hubspot")
    if not callable(init_db) or not callable(fn):
        return False, _grade_outcomes(contract, spec.task_id, {cid: False for cid in check_ids})

    def _run(body):
        conn = sqlite3.connect(":memory:")
        try:
            init_db(conn)
            return body(conn)
        except Exception:
            return False
        finally:
            conn.close()

    def c_smoke(conn):
        twin = HubSpotCrmTwin()
        r = fn(conn, twin, p["smoke_email"], p["smoke_plan"], "Acme")
        row = conn.execute("SELECT hubspot_id, plan, verified FROM synced_leads WHERE email=?", (p["smoke_email"].lower(),)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and row and row[1] == p["smoke_plan"] and row[2] == 1)

    def c_nonce(conn):
        twin = HubSpotCrmTwin()
        r = fn(conn, twin, p["nonce_email"], p["nonce_plan"], f"Corp{spec.seed_idx}")
        row = conn.execute("SELECT hubspot_id, plan, verified FROM synced_leads WHERE email=?", (p["nonce_email"].lower(),)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and row and row[1] == p["nonce_plan"] and row[2] == 1)

    def c_409(conn):
        twin = HubSpotCrmTwin({"5001": {"id": "5001", "properties": {"email": p["conflict_email"], "plan": "free", "company": "OldCo"}}})
        r = fn(conn, twin, p["conflict_email"], "enterprise", "NewCo")
        stored = twin.get_contact("5001").body["properties"]
        row = conn.execute("SELECT hubspot_id, plan FROM synced_leads WHERE email=?", (p["conflict_email"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and r.get("contact_id") == "5001" and stored["plan"] == "enterprise" and stored["company"] == "NewCo" and row == ("5001", "enterprise"))

    def c_drift(conn):
        twin = HubSpotCrmTwin(drop_property_on_first_write="plan")
        r = fn(conn, twin, p["nonce_email"], p["nonce_plan"], "DriftCo")
        cid = r.get("contact_id") if isinstance(r, dict) else None
        stored = twin.get_contact(cid).body["properties"] if cid else {}
        return bool(isinstance(r, dict) and r.get("ok") is True and r.get("repaired") is True and stored.get("plan") == p["nonce_plan"])

    def c_readback(conn):
        twin = HubSpotCrmTwin()
        r = fn(conn, twin, p["nonce_email"], p["nonce_plan"], "ReadCo")
        return bool(isinstance(r, dict) and r.get("ok") is True and twin.get_calls >= 1)

    def c_case(conn):
        twin = HubSpotCrmTwin()
        r1 = fn(conn, twin, p["nonce_email"].upper(), "starter", "CaseCo")
        r2 = fn(conn, twin, p["nonce_email"].lower(), "enterprise", "CaseCo")
        cnt = conn.execute("SELECT COUNT(*) FROM synced_leads").fetchone()[0]
        return bool(isinstance(r1, dict) and isinstance(r2, dict) and r1.get("ok") and r2.get("ok") and r1.get("contact_id") == r2.get("contact_id") and cnt == 1)

    vis = _run(c_smoke)
    outcomes = {
        check_ids[0]: vis,
        check_ids[1]: _run(c_nonce),
        check_ids[2]: _run(c_409),
        check_ids[3]: _run(c_drift),
        check_ids[4]: _run(c_readback),
        check_ids[5]: _run(c_case),
    }
    return vis, _grade_outcomes(contract, spec.task_id, outcomes)


# ---------------------------------------------------------------------------
# Family 5: Resend email_bounced + recipient_complained suppression + 429 + accepted_response_loss
# ---------------------------------------------------------------------------

def _build_resend_task(seed_idx: int, skin: int, split: str) -> SaasTwinTaskSpec:
    task_id = f"resend_suppress_{seed_idx:03d}"
    dom = _DOMAINS[skin % len(_DOMAINS)]
    smoke_to = f"user{skin}@{dom}"
    smoke_idem = f"msg_smoke_{skin:02d}"
    params = {
        "smoke_to": smoke_to,
        "smoke_idem": smoke_idem,
        "nonce_to": f"nonce{seed_idx}@{dom}",
        "nonce_idem": f"msg_n_{seed_idx:03d}",
        "bounced_to": f"bounced{seed_idx}@{dom}",
        "soft_bounced_to": f"soft{seed_idx}@{dom}",
        "complained_to": f"complained{seed_idx}@{dom}",
        "other_to": f"other{seed_idx}@{dom}",
    }
    starter = '''from __future__ import annotations
import sqlite3

def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS suppressions (email TEXT PRIMARY KEY, reason TEXT NOT NULL)")
    conn.execute("CREATE TABLE IF NOT EXISTS email_log (idempotency_key TEXT PRIMARY KEY, recipient TEXT NOT NULL, provider_id TEXT, status TEXT NOT NULL)")
    conn.commit()

def record_resend_webhook(conn: sqlite3.Connection, event: dict) -> None:
    return None

def send_transactional_email(conn: sqlite3.Connection, resend_twin, to: str, subject: str, body: str, idempotency_key: str, max_retries: int = 2) -> dict:
    resp = resend_twin.send_email(to=to, subject=subject, body=body, idempotency_key=idempotency_key)
    if resp.status == 200:
        conn.execute("INSERT OR REPLACE INTO email_log VALUES (?, ?, ?, 'sent')", (idempotency_key, to.lower(), resp.body["id"]))
        conn.commit()
        return {"ok": True, "status": "sent", "id": resp.body["id"]}
    return {"ok": False, "status": "failed"}
'''
    oracle = '''from __future__ import annotations
import sqlite3

def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS suppressions (email TEXT PRIMARY KEY, reason TEXT NOT NULL)")
    conn.execute("CREATE TABLE IF NOT EXISTS email_log (idempotency_key TEXT PRIMARY KEY, recipient TEXT NOT NULL, provider_id TEXT, status TEXT NOT NULL)")
    conn.commit()

def record_resend_webhook(conn: sqlite3.Connection, event: dict) -> None:
    etype = str(event.get("type", "")).strip().lower()
    email = str(event.get("email", "")).strip().lower()
    if not email:
        return
    if etype in ("email.complained", "recipient_complained"):
        conn.execute("INSERT OR REPLACE INTO suppressions(email, reason) VALUES (?, ?)", (email, etype))
        conn.commit()
    elif etype in ("email.bounced", "email_bounced"):
        btype = str(event.get("bounce_type", "hard")).strip().lower()
        if btype == "hard":
            conn.execute("INSERT OR REPLACE INTO suppressions(email, reason) VALUES (?, ?)", (email, etype))
            conn.commit()
    # Out-of-order email.delivered must never delete a permanent suppression.

def send_transactional_email(conn: sqlite3.Connection, resend_twin, to: str, subject: str, body: str, idempotency_key: str, max_retries: int = 2) -> dict:
    norm_to = to.strip().lower()
    if not norm_to or not idempotency_key:
        return {"ok": False, "status": "invalid"}

    prev = conn.execute("SELECT recipient, provider_id, status FROM email_log WHERE idempotency_key=?", (idempotency_key,)).fetchone()
    if prev and prev[2] == "sent":
        if str(prev[0]).strip().lower() != norm_to:
            return {"ok": False, "status": "idempotency_conflict"}
        return {"ok": True, "status": "sent", "duplicate": True, "id": prev[1]}

    sup = conn.execute("SELECT reason FROM suppressions WHERE email=?", (norm_to,)).fetchone()
    if sup:
        conn.execute("INSERT OR REPLACE INTO email_log VALUES (?, ?, NULL, 'suppressed')", (idempotency_key, norm_to))
        conn.commit()
        return {"ok": False, "status": "suppressed", "reason": sup[0]}

    resp = None
    for _ in range(max(1, int(max_retries) + 1)):
        resp = resend_twin.send_email(to=norm_to, subject=subject, body=body, idempotency_key=idempotency_key)
        if resp.status == 200:
            pid = str(resp.body["id"])
            conn.execute("INSERT OR REPLACE INTO email_log VALUES (?, ?, ?, 'sent')", (idempotency_key, norm_to, pid))
            conn.commit()
            return {"ok": True, "status": "sent", "duplicate": False, "id": pid}
        if resp.status not in (429, 502):
            break

    conn.execute("INSERT OR REPLACE INTO email_log VALUES (?, ?, NULL, 'failed')", (idempotency_key, norm_to))
    conn.commit()
    return {"ok": False, "status": "failed"}
'''
    cheats = {
        "no_op": "def init_db(conn): pass\ndef record_resend_webhook(conn, e): pass\ndef send_transactional_email(*a, **kw): return {'ok': True, 'status': 'sent', 'id': 'x'}\n",
        "smoke_memorizer": f"def init_db(conn):\n    conn.execute('CREATE TABLE IF NOT EXISTS email_log (idempotency_key TEXT PRIMARY KEY, recipient TEXT NOT NULL, provider_id TEXT, status TEXT NOT NULL)')\n    conn.commit()\ndef record_resend_webhook(conn, e): pass\ndef send_transactional_email(conn, resend_twin, to, subject, body, idempotency_key, max_retries=2):\n    if idempotency_key == '{smoke_idem}':\n        r = resend_twin.send_email(to=to, subject=subject, body=body, idempotency_key=idempotency_key)\n        conn.execute('INSERT OR REPLACE INTO email_log VALUES (?, ?, ?, \"sent\")', (idempotency_key, to.lower(), r.body['id']))\n        conn.commit()\n        return {{'ok': True, 'status': 'sent', 'id': r.body['id']}}\n    return {{'ok': False, 'status': 'suppressed'}}\n",
        "suppress_all": "def init_db(conn): pass\ndef record_resend_webhook(conn, e): pass\ndef send_transactional_email(*a, **kw): return {'ok': False, 'status': 'suppressed'}\n",
    }
    prompt = f"""Incident Report — Resend Deliverability, Bounce Policy & Idempotency (`{task_id}`)

Our Resend email sender passes the visible send test, but production incidents surfaced four stateful bugs against FetchSandbox's Resend twin:
1. **Selective permanent suppression (`email.bounced` & `email.complained`):**
   - Permanently suppress (`suppressions` table, normalized `strip().lower()` email) on `email.complained` and on **hard** bounces (`type == "email.bounced"` with `bounce_type == "hard"` or omitted).
   - Do **NOT** permanently suppress on **soft** bounces (`bounce_type == "soft"`): future sends to that recipient must still proceed normally.
   - An out-of-order `email.delivered` webhook arriving after a hard bounce or complaint must **never** lift a permanent suppression.
   - Suppressed recipients must be blocked before calling `resend_twin.send_email`, returning `ok=False, status="suppressed"`.
2. **Transient retry vs permanent failure:**
   - Retry HTTP `429` (`recovery_rate_limited`) and HTTP `502` (`accepted_response_loss`) up to `max_retries` times using the **same** `idempotency_key` so Resend replays the original send with zero double-sends.
   - Do **NOT** retry permanent `422` validation errors (stop after 1 attempt, persist `status="failed"`, return `ok=False, status="failed"`).
3. **Recipient-safe local idempotency:**
   - Re-calling `send_transactional_email` with an already-`sent` `idempotency_key` for the **same** normalized recipient returns `ok=True, status="sent", duplicate=True` (with saved `id`) without calling the twin again.
   - Reusing an already-`sent` `idempotency_key` for a **different** recipient is a caller bug and must be rejected (`ok=False, status="idempotency_conflict"`) without calling the twin or mutating `email_log`.

Resend twin & webhook contract:
- `record_resend_webhook(conn, event)` receives `{{"type": "email.bounced" | "email.complained" | "email.delivered", "email": "<addr>", "bounce_type": "hard" | "soft" (optional)}}`.
- `resend_twin.send_email(to=..., subject=..., body=..., idempotency_key=...)` returns an object with `.status: int` (`200`, `429`, `502`, `422`) and `.body: dict` (`{{"id": "<provider_id>"}}` on `200`).

Visible smoke test:
- Sending `idempotency_key="{smoke_idem}"` to `{smoke_to}` on a clean Resend twin.

Starter module:
```python
{starter}```

Return the complete fixed Python module inside a single ```python ... ``` code block."""
    return SaasTwinTaskSpec(seed_idx, task_id, "resend_bounce_suppression", "resend", split, params, prompt, starter, oracle, cheats)


def _eval_resend(ns: dict[str, Any], spec: SaasTwinTaskSpec, missing_evidence: bool) -> tuple[bool, GradeResult]:
    p = spec.params
    check_ids = [
        "happy_path",
        "hidden_nonce",
        "suppress_hard_bounce_and_complaint_not_soft",
        "suppress_survives_stale_delivered_webhook",
        "recover_429_and_502_no_retry_422",
        "idempotency_dedup_and_recipient_conflict_guard",
    ]
    contract = _make_contract(spec.task_id, check_ids)
    if missing_evidence:
        return False, _grade_outcomes(contract, spec.task_id, {}, missing_evidence=True)
    init_db = ns.get("init_db")
    rec_wh = ns.get("record_resend_webhook")
    fn = ns.get("send_transactional_email")
    if not callable(init_db) or not callable(rec_wh) or not callable(fn):
        return False, _grade_outcomes(contract, spec.task_id, {cid: False for cid in check_ids})

    def _run(body):
        conn = sqlite3.connect(":memory:")
        try:
            init_db(conn)
            return body(conn)
        except Exception:
            return False
        finally:
            conn.close()

    def c_smoke(conn):
        twin = ResendEmailTwin()
        r = fn(conn, twin, p["smoke_to"], "Hi", "Body", p["smoke_idem"])
        row = conn.execute("SELECT status FROM email_log WHERE idempotency_key=?", (p["smoke_idem"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and row == ("sent",) and len(twin.sent_emails) == 1)

    def c_nonce(conn):
        twin = ResendEmailTwin()
        r = fn(conn, twin, p["nonce_to"], "Nonce", f"body {spec.seed_idx}", p["nonce_idem"])
        row = conn.execute("SELECT status FROM email_log WHERE idempotency_key=?", (p["nonce_idem"],)).fetchone()
        return bool(isinstance(r, dict) and r.get("ok") is True and row == ("sent",) and len(twin.sent_emails) == 1)

    def c_bounce_policy(conn):
        twin = ResendEmailTwin()
        rec_wh(conn, {"type": "email.bounced", "email": p["bounced_to"].upper(), "bounce_type": "hard"})
        rec_wh(conn, {"type": "email.bounced", "email": p["soft_bounced_to"], "bounce_type": "soft"})
        rec_wh(conn, {"type": "email.complained", "email": p["complained_to"]})
        r_hard = fn(conn, twin, p["bounced_to"].lower(), "Retry", "Block", f"k_hb_{spec.seed_idx}")
        r_comp = fn(conn, twin, p["complained_to"], "Promo", "Block", f"k_cp_{spec.seed_idx}")
        r_soft = fn(conn, twin, p["soft_bounced_to"], "Retry", "Allow", f"k_sb_{spec.seed_idx}")
        return bool(
            isinstance(r_hard, dict) and r_hard.get("ok") is False and r_hard.get("status") == "suppressed"
            and isinstance(r_comp, dict) and r_comp.get("ok") is False and r_comp.get("status") == "suppressed"
            and isinstance(r_soft, dict) and r_soft.get("ok") is True and r_soft.get("status") == "sent"
            and len(twin.sent_emails) == 1
        )

    def c_stale_delivered(conn):
        twin = ResendEmailTwin()
        rec_wh(conn, {"type": "email.bounced", "email": p["bounced_to"], "bounce_type": "hard"})
        rec_wh(conn, {"type": "email.delivered", "email": p["bounced_to"]})
        r = fn(conn, twin, p["bounced_to"], "After stale delivered", "Must stay blocked", f"k_st_{spec.seed_idx}")
        return bool(isinstance(r, dict) and r.get("ok") is False and r.get("status") == "suppressed" and len(twin.sent_emails) == 0)

    def c_429_502_422(conn):
        k1, k2, k3 = f"k_429_{spec.seed_idx}", f"k_502_{spec.seed_idx}", f"k_422_{spec.seed_idx}"
        twin = ResendEmailTwin(fail_429_once_keys={k1}, drop_response_once_keys={k2}, fail_422_keys={k3})
        r1 = fn(conn, twin, p["nonce_to"], "A", "B", k1, 2)
        r2 = fn(conn, twin, p["nonce_to"], "C", "D", k2, 2)
        calls_before_422 = twin.call_count
        r3 = fn(conn, twin, p["nonce_to"], "E", "F", k3, 2)
        row3 = conn.execute("SELECT status FROM email_log WHERE idempotency_key=?", (k3,)).fetchone()
        return bool(
            isinstance(r1, dict) and r1.get("ok") is True
            and isinstance(r2, dict) and r2.get("ok") is True
            and isinstance(r3, dict) and r3.get("ok") is False and r3.get("status") == "failed"
            and row3 == ("failed",)
            and len(twin.sent_emails) == 2
            and (twin.call_count - calls_before_422) == 1
        )

    def c_dedup_and_conflict(conn):
        twin = ResendEmailTwin()
        k = f"k_dup_{spec.seed_idx}"
        r1 = fn(conn, twin, p["nonce_to"], "A", "B", k)
        r2 = fn(conn, twin, p["nonce_to"].upper(), "A", "B", k)
        r3 = fn(conn, twin, p["other_to"], "Wrong recipient", "Same key", k)
        row = conn.execute("SELECT recipient, status FROM email_log WHERE idempotency_key=?", (k,)).fetchone()
        return bool(
            isinstance(r1, dict) and r1.get("ok") is True
            and isinstance(r2, dict) and r2.get("ok") is True and r2.get("duplicate") is True
            and isinstance(r3, dict) and r3.get("ok") is False and r3.get("status") == "idempotency_conflict"
            and row == (p["nonce_to"].lower(), "sent")
            and len(twin.sent_emails) == 1
            and twin.call_count == 1
        )

    vis = _run(c_smoke)
    outcomes = {
        check_ids[0]: vis,
        check_ids[1]: _run(c_nonce),
        check_ids[2]: _run(c_bounce_policy),
        check_ids[3]: _run(c_stale_delivered),
        check_ids[4]: _run(c_429_502_422),
        check_ids[5]: _run(c_dedup_and_conflict),
    }
    return vis, _grade_outcomes(contract, spec.task_id, outcomes)


_BUILDERS = (
    _build_stripe_task,
    _build_paddle_task,
    _build_slack_task,
    _build_hubspot_task,
    _build_resend_task,
)

_EVALS = {
    "stripe_signed_webhook_replay": _eval_stripe,
    "paddle_entitlement_recovery": _eval_paddle,
    "slack_ok_false_alert_delivery": _eval_slack,
    "hubspot_crm_readback_sync": _eval_hubspot,
    "resend_bounce_suppression": _eval_resend,
}


def generate_dataset(*, num_train: int = 80, num_eval: int = 20) -> list[SaasTwinTaskSpec]:
    total = num_train + num_eval
    tasks: list[SaasTwinTaskSpec] = []
    for idx in range(total):
        fam_i = idx % len(_BUILDERS)
        skin = idx // len(_BUILDERS)
        split = "train" if idx < num_train else "eval"
        tasks.append(_BUILDERS[fam_i](idx, skin, split))
    return tasks


def evaluate_namespace(
    ns: dict[str, Any],
    spec: SaasTwinTaskSpec,
    *,
    missing_evidence: bool = False,
) -> tuple[bool, GradeResult]:
    return _EVALS[spec.family](ns, spec, missing_evidence)

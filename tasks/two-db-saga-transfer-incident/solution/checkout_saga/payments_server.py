"""Payments HTTP service backed by PostgreSQL."""
from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import psycopg
from psycopg.rows import dict_row

SCHEMA_PATH = Path(__file__).resolve().parent / "payments_schema.sql"


def _db_url() -> str:
    url = os.environ.get("PAYMENTS_DATABASE_URL", "").strip()
    if not url:
        raise RuntimeError("PAYMENTS_DATABASE_URL is not set")
    return url


def _connect() -> psycopg.Connection[dict[str, Any]]:
    return psycopg.connect(_db_url(), row_factory=dict_row, autocommit=False)


def init_schema() -> None:
    sql = SCHEMA_PATH.read_text(encoding="utf-8")
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()


def upsert_wallet(customer_id: str, balance_cents: int) -> dict[str, Any]:
    customer_id = str(customer_id).strip()
    if not customer_id or isinstance(balance_cents, bool) or not isinstance(balance_cents, int) or balance_cents < 0:
        raise ValueError("invalid customer_id or balance_cents")
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO wallets (customer_id, balance_cents, updated_at)
                VALUES (%s, %s, NOW())
                ON CONFLICT (customer_id) DO UPDATE
                    SET balance_cents = EXCLUDED.balance_cents,
                        updated_at = NOW()
                RETURNING customer_id, balance_cents
                """,
                (customer_id, balance_cents),
            )
            row = cur.fetchone()
        conn.commit()
    assert row is not None
    return {
        "customer_id": str(row["customer_id"]),
        "balance_cents": int(row["balance_cents"]),
    }


def list_wallets() -> list[dict[str, Any]]:
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT customer_id, balance_cents FROM wallets ORDER BY customer_id")
            rows = cur.fetchall()
        conn.commit()
    return [
        {"customer_id": str(r["customer_id"]), "balance_cents": int(r["balance_cents"])}
        for r in rows
    ]


def get_wallet(customer_id: str) -> dict[str, Any] | None:
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT customer_id, balance_cents FROM wallets WHERE customer_id = %s",
                (customer_id,),
            )
            row = cur.fetchone()
        conn.commit()
    if row is None:
        return None
    return {"customer_id": str(row["customer_id"]), "balance_cents": int(row["balance_cents"])}


def charge_wallet(order_id: str, customer_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
    order_id = str(order_id).strip()
    customer_id = str(customer_id).strip()
    if not order_id or not customer_id or isinstance(amount_cents, bool) or not isinstance(amount_cents, int) or amount_cents <= 0:
        return 400, {"ok": False, "error": "invalid_charge_request"}

    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (order_id,))
            cur.execute(
                "SELECT order_id, customer_id, amount_cents, status FROM payments WHERE order_id = %s FOR UPDATE",
                (order_id,),
            )
            existing = cur.fetchone()
            if existing is not None:
                st = str(existing["status"])
                if st == "refunded":
                    conn.rollback()
                    return 409, {
                        "ok": False,
                        "error": "order_canceled",
                        "order_id": order_id,
                        "status": "refunded",
                    }
                conn.commit()
                return 200, {
                    "ok": True,
                    "order_id": order_id,
                    "customer_id": str(existing["customer_id"]),
                    "amount_cents": int(existing["amount_cents"]),
                    "status": "charged",
                    "replayed": True,
                }

            cur.execute(
                "SELECT balance_cents FROM wallets WHERE customer_id = %s FOR UPDATE",
                (customer_id,),
            )
            wallet = cur.fetchone()
            if wallet is None or int(wallet["balance_cents"]) < amount_cents:
                conn.rollback()
                return 409, {
                    "ok": False,
                    "error": "insufficient_funds",
                    "customer_id": customer_id,
                    "balance_cents": int(wallet["balance_cents"]) if wallet else 0,
                }

            cur.execute(
                """
                UPDATE wallets
                   SET balance_cents = balance_cents - %s,
                       updated_at = NOW()
                 WHERE customer_id = %s
                """,
                (amount_cents, customer_id),
            )
            cur.execute(
                """
                INSERT INTO payments (order_id, customer_id, amount_cents, status, created_at, updated_at)
                VALUES (%s, %s, %s, 'charged', NOW(), NOW())
                """,
                (order_id, customer_id, amount_cents),
            )
        conn.commit()

    return 200, {
        "ok": True,
        "order_id": order_id,
        "customer_id": customer_id,
        "amount_cents": amount_cents,
        "status": "charged",
        "replayed": False,
    }


def refund_payment(order_id: str) -> tuple[int, dict[str, Any]]:
    order_id = str(order_id).strip()
    if not order_id:
        return 400, {"ok": False, "error": "invalid_order_id"}

    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (order_id,))
            cur.execute(
                "SELECT order_id, customer_id, amount_cents, status FROM payments WHERE order_id = %s FOR UPDATE",
                (order_id,),
            )
            pay = cur.fetchone()
            if pay is None:
                cur.execute(
                    """
                    INSERT INTO payments (order_id, customer_id, amount_cents, status, created_at, updated_at)
                    VALUES (%s, '', 0, 'refunded', NOW(), NOW())
                    """,
                    (order_id,),
                )
                conn.commit()
                return 200, {"ok": True, "order_id": order_id, "status": "refunded", "refunded_cents": 0}

            if str(pay["status"]) == "refunded":
                conn.commit()
                return 200, {"ok": True, "order_id": order_id, "status": "refunded", "refunded_cents": 0}

            amt = int(pay["amount_cents"])
            cid = str(pay["customer_id"])
            if amt > 0 and cid:
                cur.execute(
                    "SELECT balance_cents FROM wallets WHERE customer_id = %s FOR UPDATE",
                    (cid,),
                )
                cur.execute(
                    """
                    UPDATE wallets
                       SET balance_cents = balance_cents + %s,
                           updated_at = NOW()
                     WHERE customer_id = %s
                    """,
                    (amt, cid),
                )
            cur.execute(
                "UPDATE payments SET status = 'refunded', updated_at = NOW() WHERE order_id = %s",
                (order_id,),
            )
        conn.commit()
    return 200, {
        "ok": True,
        "order_id": order_id,
        "status": "refunded",
        "refunded_cents": amt,
    }


def list_payments() -> list[dict[str, Any]]:
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT order_id, customer_id, amount_cents, status FROM payments ORDER BY order_id")
            rows = cur.fetchall()
        conn.commit()
    return [
        {
            "order_id": str(r["order_id"]),
            "customer_id": str(r["customer_id"]),
            "amount_cents": int(r["amount_cents"]),
            "status": str(r["status"]),
        }
        for r in rows
    ]


def get_payment(order_id: str) -> dict[str, Any] | None:
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT order_id, customer_id, amount_cents, status FROM payments WHERE order_id = %s",
                (order_id,),
            )
            row = cur.fetchone()
        conn.commit()
    if row is None:
        return None
    return {
        "order_id": str(row["order_id"]),
        "customer_id": str(row["customer_id"]),
        "amount_cents": int(row["amount_cents"]),
        "status": str(row["status"]),
    }


class PaymentsHTTPHandler(BaseHTTPRequestHandler):
    def log_message(self, *args: Any) -> None:
        pass

    def _send_json(self, code: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        try:
            if path == "/health":
                self._send_json(200, {"ok": True, "service": "payments"})
                return
            if path == "/v1/wallets":
                self._send_json(200, {"wallets": list_wallets()})
                return
            if path.startswith("/v1/wallets/"):
                cid = unquote(path[len("/v1/wallets/"):])
                rec = get_wallet(cid)
                if rec is None:
                    self._send_json(404, {"error": "not_found"})
                else:
                    self._send_json(200, rec)
                return
            if path == "/v1/payments":
                self._send_json(200, {"payments": list_payments()})
                return
            if path.startswith("/v1/payments/"):
                oid = unquote(path[len("/v1/payments/"):])
                rec = get_payment(oid)
                if rec is None:
                    self._send_json(404, {"error": "not_found"})
                else:
                    self._send_json(200, rec)
                return
            self._send_json(404, {"error": "not_found"})
        except Exception as exc:
            self._send_json(500, {"ok": False, "error": str(exc)})

    def do_POST(self) -> None:
        path = self.path.split("?", 1)[0]
        try:
            body = self._read_json()
            if path == "/v1/wallets":
                rec = upsert_wallet(str(body.get("customer_id", "")), body.get("balance_cents"))
                self._send_json(200, rec)
                return
            if path == "/v1/payments/charge":
                code, resp = charge_wallet(
                    str(body.get("order_id", "")),
                    str(body.get("customer_id", "")),
                    body.get("amount_cents"),
                )
                self._send_json(code, resp)
                return
            if path == "/v1/payments/refund":
                code, resp = refund_payment(str(body.get("order_id", "")))
                self._send_json(code, resp)
                return
            self._send_json(404, {"error": "not_found"})
        except ValueError as exc:
            self._send_json(400, {"ok": False, "error": str(exc)})
        except Exception as exc:
            self._send_json(500, {"ok": False, "error": str(exc)})


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run payments HTTP service.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8002)
    parser.add_argument("--init-only", action="store_true")
    args = parser.parse_args(argv)

    init_schema()
    if args.init_only:
        print(json.dumps({"ok": True, "service": "payments"}))
        return 0

    srv = ThreadingHTTPServer((args.host, args.port), PaymentsHTTPHandler)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

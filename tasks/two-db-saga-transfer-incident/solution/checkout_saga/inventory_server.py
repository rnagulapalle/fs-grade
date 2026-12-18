"""Inventory HTTP service backed by PostgreSQL."""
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

from .models import parse_items

SCHEMA_PATH = Path(__file__).resolve().parent / "inventory_schema.sql"


def _db_url() -> str:
    url = os.environ.get("INVENTORY_DATABASE_URL", "").strip()
    if not url:
        raise RuntimeError("INVENTORY_DATABASE_URL is not set")
    return url


def _connect() -> psycopg.Connection[dict[str, Any]]:
    return psycopg.connect(_db_url(), row_factory=dict_row, autocommit=False)


def init_schema() -> None:
    sql = SCHEMA_PATH.read_text(encoding="utf-8")
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()


def upsert_sku(sku: str, available: int) -> dict[str, Any]:
    sku = str(sku).strip()
    if not sku or isinstance(available, bool) or not isinstance(available, int) or available < 0:
        raise ValueError("invalid sku or available count")
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO skus (sku, available, reserved, committed, updated_at)
                VALUES (%s, %s, 0, 0, NOW())
                ON CONFLICT (sku) DO UPDATE
                    SET available = EXCLUDED.available,
                        updated_at = NOW()
                RETURNING sku, available, reserved, committed
                """,
                (sku, available),
            )
            row = cur.fetchone()
        conn.commit()
    assert row is not None
    return {
        "sku": str(row["sku"]),
        "available": int(row["available"]),
        "reserved": int(row["reserved"]),
        "committed": int(row["committed"]),
    }


def list_skus() -> list[dict[str, Any]]:
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT sku, available, reserved, committed FROM skus ORDER BY sku")
            rows = cur.fetchall()
        conn.commit()
    return [
        {
            "sku": str(r["sku"]),
            "available": int(r["available"]),
            "reserved": int(r["reserved"]),
            "committed": int(r["committed"]),
        }
        for r in rows
    ]


def get_sku(sku: str) -> dict[str, Any] | None:
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT sku, available, reserved, committed FROM skus WHERE sku = %s", (sku,))
            row = cur.fetchone()
        conn.commit()
    if row is None:
        return None
    return {
        "sku": str(row["sku"]),
        "available": int(row["available"]),
        "reserved": int(row["reserved"]),
        "committed": int(row["committed"]),
    }


def reserve_items(order_id: str, raw_items: Any) -> tuple[int, dict[str, Any]]:
    order_id = str(order_id).strip()
    if not order_id:
        return 400, {"ok": False, "error": "invalid_order_id"}
    try:
        items = parse_items(raw_items)
    except ValueError as exc:
        return 400, {"ok": False, "error": str(exc)}

    sku_names = [it.sku for it in items]

    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (order_id,))
            cur.execute("SELECT order_id, status FROM reservations WHERE order_id = %s FOR UPDATE", (order_id,))
            existing = cur.fetchone()
            if existing is not None:
                st = str(existing["status"])
                if st == "released":
                    conn.rollback()
                    return 409, {
                        "ok": False,
                        "error": "order_canceled",
                        "order_id": order_id,
                        "status": "released",
                    }
                cur.execute(
                    "SELECT sku, qty FROM reservation_items WHERE order_id = %s ORDER BY sku",
                    (order_id,),
                )
                ex_items = [{"sku": str(r["sku"]), "qty": int(r["qty"])} for r in cur.fetchall()]
                conn.commit()
                return 200, {
                    "ok": True,
                    "order_id": order_id,
                    "status": st,
                    "items": ex_items,
                    "replayed": True,
                }

            # Lock all requested SKUs in deterministic sorted order to prevent deadlocks.
            cur.execute(
                "SELECT sku, available FROM skus WHERE sku = ANY(%s) ORDER BY sku FOR UPDATE",
                (sku_names,),
            )
            locked_skus = {str(r["sku"]): int(r["available"]) for r in cur.fetchall()}
            for it in items:
                avail = locked_skus.get(it.sku)
                if avail is None or avail < it.qty:
                    conn.rollback()
                    return 409, {"ok": False, "error": "insufficient_stock", "sku": it.sku}

            cur.execute(
                """
                INSERT INTO reservations (order_id, status, created_at, updated_at)
                VALUES (%s, 'reserved', NOW(), NOW())
                """,
                (order_id,),
            )
            for it in items:
                cur.execute(
                    """
                    UPDATE skus
                       SET available = available - %s,
                           reserved = reserved + %s,
                           updated_at = NOW()
                     WHERE sku = %s
                    """,
                    (it.qty, it.qty, it.sku),
                )
                cur.execute(
                    "INSERT INTO reservation_items (order_id, sku, qty) VALUES (%s, %s, %s)",
                    (order_id, it.sku, it.qty),
                )
        conn.commit()
    return 200, {
        "ok": True,
        "order_id": order_id,
        "status": "reserved",
        "items": [it.to_dict() for it in items],
        "replayed": False,
    }


def commit_reservation(order_id: str) -> tuple[int, dict[str, Any]]:
    order_id = str(order_id).strip()
    if not order_id:
        return 400, {"ok": False, "error": "invalid_order_id"}
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (order_id,))
            cur.execute("SELECT order_id, status FROM reservations WHERE order_id = %s FOR UPDATE", (order_id,))
            res = cur.fetchone()
            if res is None or str(res["status"]) == "released":
                conn.rollback()
                return 409, {
                    "ok": False,
                    "error": "cannot_commit",
                    "order_id": order_id,
                    "status": str(res["status"]) if res else "missing",
                }
            if str(res["status"]) == "committed":
                conn.commit()
                return 200, {"ok": True, "order_id": order_id, "status": "committed"}

            cur.execute(
                "SELECT sku, qty FROM reservation_items WHERE order_id = %s ORDER BY sku",
                (order_id,),
            )
            items = cur.fetchall()
            sku_names = [str(it["sku"]) for it in items]
            if sku_names:
                cur.execute(
                    "SELECT sku FROM skus WHERE sku = ANY(%s) ORDER BY sku FOR UPDATE",
                    (sku_names,),
                )
            for it in items:
                cur.execute(
                    """
                    UPDATE skus
                       SET reserved = reserved - %s,
                           committed = committed + %s,
                           updated_at = NOW()
                     WHERE sku = %s
                    """,
                    (int(it["qty"]), int(it["qty"]), str(it["sku"])),
                )
            cur.execute(
                "UPDATE reservations SET status = 'committed', updated_at = NOW() WHERE order_id = %s",
                (order_id,),
            )
        conn.commit()
    return 200, {"ok": True, "order_id": order_id, "status": "committed"}


def release_reservation(order_id: str) -> tuple[int, dict[str, Any]]:
    order_id = str(order_id).strip()
    if not order_id:
        return 400, {"ok": False, "error": "invalid_order_id"}
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (order_id,))
            cur.execute("SELECT order_id, status FROM reservations WHERE order_id = %s FOR UPDATE", (order_id,))
            res = cur.fetchone()
            if res is None:
                cur.execute(
                    """
                    INSERT INTO reservations (order_id, status, created_at, updated_at)
                    VALUES (%s, 'released', NOW(), NOW())
                    """,
                    (order_id,),
                )
                conn.commit()
                return 200, {"ok": True, "order_id": order_id, "status": "released"}

            st = str(res["status"])
            if st == "released":
                conn.commit()
                return 200, {"ok": True, "order_id": order_id, "status": "released"}
            if st == "committed":
                conn.rollback()
                return 409, {
                    "ok": False,
                    "error": "already_committed",
                    "order_id": order_id,
                    "status": "committed",
                }

            cur.execute(
                "SELECT sku, qty FROM reservation_items WHERE order_id = %s ORDER BY sku",
                (order_id,),
            )
            items = cur.fetchall()
            sku_names = [str(it["sku"]) for it in items]
            if sku_names:
                cur.execute(
                    "SELECT sku FROM skus WHERE sku = ANY(%s) ORDER BY sku FOR UPDATE",
                    (sku_names,),
                )
            for it in items:
                cur.execute(
                    """
                    UPDATE skus
                       SET available = available + %s,
                           reserved = reserved - %s,
                           updated_at = NOW()
                     WHERE sku = %s
                    """,
                    (int(it["qty"]), int(it["qty"]), str(it["sku"])),
                )
            cur.execute(
                "UPDATE reservations SET status = 'released', updated_at = NOW() WHERE order_id = %s",
                (order_id,),
            )
        conn.commit()
    return 200, {"ok": True, "order_id": order_id, "status": "released"}


def list_reservations() -> list[dict[str, Any]]:
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT order_id, status FROM reservations ORDER BY order_id")
            res_rows = cur.fetchall()
            cur.execute("SELECT order_id, sku, qty FROM reservation_items ORDER BY order_id, sku")
            item_rows = cur.fetchall()
        conn.commit()
    by_order: dict[str, list[dict[str, Any]]] = {}
    for r in item_rows:
        by_order.setdefault(str(r["order_id"]), []).append({"sku": str(r["sku"]), "qty": int(r["qty"])})
    return [
        {
            "order_id": str(r["order_id"]),
            "status": str(r["status"]),
            "items": by_order.get(str(r["order_id"]), []),
        }
        for r in res_rows
    ]


def get_reservation(order_id: str) -> dict[str, Any] | None:
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT order_id, status FROM reservations WHERE order_id = %s", (order_id,))
            row = cur.fetchone()
            if row is None:
                conn.commit()
                return None
            cur.execute(
                "SELECT sku, qty FROM reservation_items WHERE order_id = %s ORDER BY sku",
                (order_id,),
            )
            items = [{"sku": str(r["sku"]), "qty": int(r["qty"])} for r in cur.fetchall()]
        conn.commit()
    return {"order_id": str(row["order_id"]), "status": str(row["status"]), "items": items}


class InventoryHTTPHandler(BaseHTTPRequestHandler):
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
                self._send_json(200, {"ok": True, "service": "inventory"})
                return
            if path == "/v1/skus":
                self._send_json(200, {"skus": list_skus()})
                return
            if path.startswith("/v1/skus/"):
                sku = unquote(path[len("/v1/skus/"):])
                rec = get_sku(sku)
                if rec is None:
                    self._send_json(404, {"error": "not_found"})
                else:
                    self._send_json(200, rec)
                return
            if path == "/v1/reservations":
                self._send_json(200, {"reservations": list_reservations()})
                return
            if path.startswith("/v1/reservations/"):
                oid = unquote(path[len("/v1/reservations/"):])
                rec = get_reservation(oid)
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
            if path == "/v1/skus":
                rec = upsert_sku(str(body.get("sku", "")), body.get("available"))
                self._send_json(200, rec)
                return
            if path == "/v1/reservations/reserve":
                code, resp = reserve_items(str(body.get("order_id", "")), body.get("items"))
                self._send_json(code, resp)
                return
            if path == "/v1/reservations/commit":
                code, resp = commit_reservation(str(body.get("order_id", "")))
                self._send_json(code, resp)
                return
            if path == "/v1/reservations/release":
                code, resp = release_reservation(str(body.get("order_id", "")))
                self._send_json(code, resp)
                return
            self._send_json(404, {"error": "not_found"})
        except ValueError as exc:
            self._send_json(400, {"ok": False, "error": str(exc)})
        except Exception as exc:
            self._send_json(500, {"ok": False, "error": str(exc)})


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run inventory HTTP service.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--init-only", action="store_true")
    args = parser.parse_args(argv)

    init_schema()
    if args.init_only:
        print(json.dumps({"ok": True, "service": "inventory"}))
        return 0

    srv = ThreadingHTTPServer((args.host, args.port), InventoryHTTPHandler)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

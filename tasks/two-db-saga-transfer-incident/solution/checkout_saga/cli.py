"""Public CLI for the checkout coordinator."""
from __future__ import annotations

import argparse
import json
import os
import sys

from . import coordinator, coordinator_store as store, verifier


def _default_timeout() -> float:
    raw = os.environ.get("REQUEST_TIMEOUT_SEC", "2.0")
    try:
        return max(0.1, float(raw))
    except ValueError:
        return 2.0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="checkout_saga.cli", description="Checkout coordinator CLI.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init-coordinator", help="Initialize coordinator state store.")

    p_co = sub.add_parser("checkout", help="Submit a checkout order.")
    p_co.add_argument("--order-id", required=True)
    p_co.add_argument("--customer-id", required=True)
    p_co.add_argument("--amount-cents", type=int, required=True)
    p_co.add_argument("--items", required=True, help="JSON list of {sku, qty} objects.")
    p_co.add_argument("--timeout-sec", type=float, default=_default_timeout())

    p_st = sub.add_parser("status", help="Inspect order status.")
    p_st.add_argument("--order-id", required=True)

    p_rec = sub.add_parser("recover", help="Recover non-terminal orders.")
    p_rec.add_argument("--timeout-sec", type=float, default=_default_timeout())

    p_ver = sub.add_parser("verify", help="Verify cross-service consistency.")
    p_ver.add_argument("--timeout-sec", type=float, default=_default_timeout())

    args = parser.parse_args(argv)

    if args.cmd == "init-coordinator":
        store.init_db()
        print(json.dumps({"ok": True}))
        return 0

    if args.cmd == "checkout":
        try:
            raw_items = json.loads(args.items)
            res = coordinator.submit_order(
                args.order_id,
                args.customer_id,
                args.amount_cents,
                raw_items,
                timeout_sec=args.timeout_sec,
            )
            print(json.dumps(res))
            return 0 if res.get("status") in ("confirmed", "aborted") else 1
        except Exception as exc:
            print(json.dumps({"ok": False, "error": str(exc)}), file=sys.stderr)
            return 1

    if args.cmd == "status":
        rec = store.get_order(args.order_id)
        if rec is None:
            print(json.dumps({"ok": False, "error": "order_not_found"}), file=sys.stderr)
            return 1
        print(json.dumps(rec.to_dict()))
        return 0

    if args.cmd == "recover":
        try:
            res = coordinator.recover_orders(timeout_sec=args.timeout_sec)
            print(json.dumps(res))
            return 0 if int(res.get("errors", 0)) == 0 else 1
        except Exception as exc:
            print(json.dumps({"ok": False, "error": str(exc)}), file=sys.stderr)
            return 1

    if args.cmd == "verify":
        try:
            res = verifier.verify_all(timeout_sec=args.timeout_sec)
            print(json.dumps(res))
            return 0 if res.get("ok") is True else 1
        except Exception as exc:
            print(json.dumps({"ok": False, "error": str(exc)}), file=sys.stderr)
            return 1

    return 2


if __name__ == "__main__":
    raise SystemExit(main())

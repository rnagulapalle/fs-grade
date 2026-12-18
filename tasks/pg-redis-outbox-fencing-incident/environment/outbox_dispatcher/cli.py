"""CLI entrypoint for the order event dispatch service."""
from __future__ import annotations

import argparse
import json
import sys

from .db import get_order_status, init_db
from .models import InvalidEventError
from .outbox import record_event
from .reconciler import recover, verify
from .worker import run_worker


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="outbox_dispatcher")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init-db")

    p_rec_evt = sub.add_parser("record-event")
    p_rec_evt.add_argument("--event-id", required=True)
    p_rec_evt.add_argument("--entity-id", required=True)
    p_rec_evt.add_argument("--status", required=True)
    p_rec_evt.add_argument("--version", type=int, required=True)
    p_rec_evt.add_argument("--amount-cents", type=int, required=True)

    p_worker = sub.add_parser("run-worker")
    p_worker.add_argument("--worker-id", required=True)
    p_worker.add_argument("--max-events", type=int, default=20)
    p_worker.add_argument("--lease-ttl-ms", type=int, default=5000)
    p_worker.add_argument("--poll-ms", type=int, default=200)

    p_recover = sub.add_parser("recover")
    p_recover.add_argument("--lease-ttl-ms", type=int, default=5000)

    p_status = sub.add_parser("status")
    p_status.add_argument("--entity-id", required=True)

    sub.add_parser("verify")

    args = parser.parse_args(argv)
    try:
        if args.cmd == "init-db":
            init_db()
            print(json.dumps({"ok": True}))
            return 0
        if args.cmd == "record-event":
            res = record_event(
                event_id=args.event_id,
                entity_id=args.entity_id,
                status=args.status,
                version=args.version,
                amount_cents=args.amount_cents,
            )
            print(json.dumps(res))
            return 0
        if args.cmd == "run-worker":
            res = run_worker(
                args.worker_id,
                max_events=args.max_events,
                lease_ttl_ms=args.lease_ttl_ms,
                poll_ms=args.poll_ms,
            )
            print(json.dumps(res))
            return 0
        if args.cmd == "recover":
            res = recover(lease_ttl_ms=args.lease_ttl_ms)
            print(json.dumps(res))
            return 0
        if args.cmd == "status":
            row = get_order_status(args.entity_id)
            if row is None:
                print(json.dumps({"error": f"unknown entity_id: {args.entity_id}"}), file=sys.stderr)
                return 2
            print(json.dumps(row))
            return 0
        if args.cmd == "verify":
            res = verify()
            print(json.dumps(res))
            return 0 if res.get("ok") else 1
    except InvalidEventError as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

"""CLI entrypoint for the payment settlement service."""
from __future__ import annotations

import argparse
import json
import sys
from .db import init_db, seed_account
from .ledger import TransferRejected, submit_transfer
from .reconciler import audit, close_batch, reconcile
from .worker import run_worker


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="settlement_svc")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init-db")

    p_seed = sub.add_parser("seed-account")
    p_seed.add_argument("--account-id", required=True)
    p_seed.add_argument("--balance-cents", type=int, required=True)

    p_submit = sub.add_parser("submit")
    p_submit.add_argument("--client-ref", required=True)
    p_submit.add_argument("--from-account", required=True)
    p_submit.add_argument("--to-account", required=True)
    p_submit.add_argument("--amount-cents", type=int, required=True)

    p_worker = sub.add_parser("run-worker")
    p_worker.add_argument("--consumer", required=True)
    p_worker.add_argument("--max-messages", type=int, default=20)
    p_worker.add_argument("--reclaim-idle-ms", type=int, default=5000)
    p_worker.add_argument("--block-ms", type=int, default=200)

    p_rec = sub.add_parser("reconcile")
    p_rec.add_argument("--reclaim-idle-ms", type=int, default=5000)

    p_batch = sub.add_parser("close-batch")
    p_batch.add_argument("--batch-key", required=True)

    sub.add_parser("audit")

    args = parser.parse_args(argv)
    try:
        if args.cmd == "init-db":
            init_db()
            print(json.dumps({"ok": True}))
            return 0
        if args.cmd == "seed-account":
            print(json.dumps(seed_account(args.account_id, args.balance_cents)))
            return 0
        if args.cmd == "submit":
            print(
                json.dumps(
                    submit_transfer(
                        args.client_ref,
                        args.from_account,
                        args.to_account,
                        args.amount_cents,
                    )
                )
            )
            return 0
        if args.cmd == "run-worker":
            print(
                json.dumps(
                    run_worker(
                        args.consumer,
                        max_messages=args.max_messages,
                        reclaim_idle_ms=args.reclaim_idle_ms,
                        block_ms=args.block_ms,
                    )
                )
            )
            return 0
        if args.cmd == "reconcile":
            print(json.dumps(reconcile(reclaim_idle_ms=args.reclaim_idle_ms)))
            return 0
        if args.cmd == "close-batch":
            print(json.dumps(close_batch(args.batch_key)))
            return 0
        if args.cmd == "audit":
            print(json.dumps(audit()))
            return 0
    except TransferRejected as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

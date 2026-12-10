"""CLI entrypoint for migrator."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

from .apply import apply_migrations, rollback_migrations
from .db import connect
from .revisions import discover_revisions
from .tracker import ensure_tracker, list_applied
from .verify import verify_migrations


def _print(obj: dict[str, Any]) -> None:
    print(json.dumps(obj, sort_keys=True))


def cmd_init(args: argparse.Namespace) -> int:
    conn = connect(args.db_url)
    try:
        ensure_tracker(conn)
        _print({"ok": True})
        return 0
    finally:
        conn.close()


def cmd_status(args: argparse.Namespace) -> int:
    migrations_dir = Path(args.migrations_dir)
    conn = connect(args.db_url)
    try:
        ensure_tracker(conn)
        applied = list_applied(conn)
        revs = discover_revisions(migrations_dir)
        pending = [r.revision_id for r in revs if r.revision_id not in applied]
        _print({"applied": applied, "pending": pending})
        return 0
    finally:
        conn.close()


def cmd_apply(args: argparse.Namespace) -> int:
    try:
        result = apply_migrations(
            args.db_url,
            Path(args.migrations_dir),
            target=args.target,
            lock_dir=Path(args.lock_dir) if args.lock_dir else None,
        )
        _print(result)
        return 0
    except Exception as exc:  # noqa: BLE001 — surface to CLI
        print(str(exc), file=sys.stderr)
        return 1


def cmd_rollback(args: argparse.Namespace) -> int:
    try:
        result = rollback_migrations(
            args.db_url,
            Path(args.migrations_dir),
            steps=args.steps,
            lock_dir=Path(args.lock_dir) if args.lock_dir else None,
        )
        _print(result)
        return 0
    except Exception as exc:  # noqa: BLE001
        print(str(exc), file=sys.stderr)
        return 1


def cmd_verify(args: argparse.Namespace) -> int:
    result = verify_migrations(args.db_url, Path(args.migrations_dir))
    _print(result)
    return 0 if result.get("ok") else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="migrator")
    sub = p.add_subparsers(dest="cmd", required=True)

    init_p = sub.add_parser("init")
    init_p.add_argument("--db-url", required=True)
    init_p.set_defaults(func=cmd_init)

    status_p = sub.add_parser("status")
    status_p.add_argument("--db-url", required=True)
    status_p.add_argument("--migrations-dir", required=True)
    status_p.set_defaults(func=cmd_status)

    apply_p = sub.add_parser("apply")
    apply_p.add_argument("--db-url", required=True)
    apply_p.add_argument("--migrations-dir", required=True)
    apply_p.add_argument("--target", default=None)
    apply_p.add_argument("--lock-dir", default=None)
    apply_p.set_defaults(func=cmd_apply)

    rb_p = sub.add_parser("rollback")
    rb_p.add_argument("--db-url", required=True)
    rb_p.add_argument("--migrations-dir", required=True)
    rb_p.add_argument("--steps", type=int, default=1)
    rb_p.add_argument("--lock-dir", default=None)
    rb_p.set_defaults(func=cmd_rollback)

    ver_p = sub.add_parser("verify")
    ver_p.add_argument("--db-url", required=True)
    ver_p.add_argument("--migrations-dir", required=True)
    ver_p.set_defaults(func=cmd_verify)

    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())

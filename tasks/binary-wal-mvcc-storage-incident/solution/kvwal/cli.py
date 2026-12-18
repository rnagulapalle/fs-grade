"""Command-line interface for kvwal."""
from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from .engine import KVEngine
from .fsck import verify_data_dir


def _print_json(obj: dict[str, Any]) -> None:
    print(json.dumps(obj, sort_keys=True))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="kvwal", description="kvwal storage engine CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_init = sub.add_parser("init")
    p_init.add_argument("--data-dir", required=True)

    p_put = sub.add_parser("put")
    p_put.add_argument("--data-dir", required=True)
    p_put.add_argument("--key", required=True)
    p_put.add_argument("--value", required=True)

    p_get = sub.add_parser("get")
    p_get.add_argument("--data-dir", required=True)
    p_get.add_argument("--key", required=True)

    p_del = sub.add_parser("delete")
    p_del.add_argument("--data-dir", required=True)
    p_del.add_argument("--key", required=True)

    p_scan = sub.add_parser("scan")
    p_scan.add_argument("--data-dir", required=True)
    p_scan.add_argument("--prefix", default="")
    p_scan.add_argument("--start", default=None)
    p_scan.add_argument("--end", default=None)

    p_tx = sub.add_parser("tx")
    p_tx.add_argument("--data-dir", required=True)
    p_tx.add_argument("--ops", required=True)

    p_flush = sub.add_parser("flush")
    p_flush.add_argument("--data-dir", required=True)

    p_compact = sub.add_parser("compact")
    p_compact.add_argument("--data-dir", required=True)
    p_compact.add_argument("--segment-ids", default=None)
    p_compact.add_argument("--max-segments", type=int, default=None)

    p_verify = sub.add_parser("verify")
    p_verify.add_argument("--data-dir", required=True)

    args = parser.parse_args(argv)

    try:
        if args.cmd == "init":
            with KVEngine(args.data_dir):
                pass
            _print_json({"ok": True, "data_dir": str(args.data_dir)})
            return 0

        if args.cmd == "put":
            with KVEngine(args.data_dir) as db:
                seq = db.put(args.key, args.value.encode("utf-8"))
            _print_json({"ok": True, "key": args.key, "seq": seq})
            return 0

        if args.cmd == "get":
            with KVEngine(args.data_dir) as db:
                val = db.get(args.key)
            _print_json(
                {
                    "found": val is not None,
                    "key": args.key,
                    "value": val.decode("utf-8", errors="replace") if val is not None else None,
                }
            )
            return 0

        if args.cmd == "delete":
            with KVEngine(args.data_dir) as db:
                seq = db.delete(args.key)
            _print_json({"ok": True, "key": args.key, "seq": seq})
            return 0

        if args.cmd == "scan":
            with KVEngine(args.data_dir) as db:
                rows = db.scan(prefix=args.prefix, start=args.start, end=args.end)
            _print_json(
                {
                    "items": [
                        {"key": k, "value": v.decode("utf-8", errors="replace")} for k, v in rows
                    ]
                }
            )
            return 0

        if args.cmd == "tx":
            ops = json.loads(args.ops)
            if not isinstance(ops, list):
                raise ValueError("--ops must be a JSON list")
            with KVEngine(args.data_dir) as db:
                with db.begin() as tx:
                    for item in ops:
                        op = item.get("op")
                        key = item.get("key")
                        if op == "put":
                            tx.put(key, str(item.get("value", "")).encode("utf-8"))
                        elif op == "delete":
                            tx.delete(key)
                        else:
                            raise ValueError(f"unsupported op: {op!r}")
                    seq = tx.commit()
            _print_json({"ok": True, "seq": seq})
            return 0

        if args.cmd == "flush":
            with KVEngine(args.data_dir) as db:
                seg = db.flush()
            _print_json({"ok": True, "segment": seg})
            return 0

        if args.cmd == "compact":
            seg_ids = None
            if args.segment_ids:
                seg_ids = [int(x.strip()) for x in args.segment_ids.split(",") if x.strip()]
            with KVEngine(args.data_dir) as db:
                seg = db.compact(segment_ids=seg_ids, max_segments=args.max_segments)
            _print_json({"ok": True, "segment": seg})
            return 0

        if args.cmd == "verify":
            rep = verify_data_dir(args.data_dir)
            _print_json(rep.to_dict())
            return 0 if rep.ok else 1

    except Exception as exc:
        _print_json({"ok": False, "error": f"{type(exc).__name__}: {exc}"})
        return 1

    return 1


if __name__ == "__main__":
    raise SystemExit(main())

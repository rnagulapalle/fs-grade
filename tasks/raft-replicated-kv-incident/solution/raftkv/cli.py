"""Command-line interface for running raftkv nodes, client operations, and cluster audits."""
from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from typing import Any

from .audit import audit_cluster
from .cluster_client import ClusterClient
from .node import RaftNode
from .protocol import parse_peer_map


def _emit(obj: dict[str, Any]) -> None:
    print(json.dumps(obj, sort_keys=True), flush=True)


def _cmd_serve(args: argparse.Namespace) -> int:
    peers = parse_peer_map(args.peers)
    node = RaftNode(
        node_id=args.node_id,
        host=args.host,
        port=args.port,
        peers=peers,
        data_dir=args.data_dir,
        election_timeout_ms=args.election_timeout_ms,
        heartbeat_ms=args.heartbeat_ms,
        snapshot_threshold=args.snapshot_threshold,
    )

    stop_requested = False

    def _handle_sig(signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)

    node.start()
    _emit({"ok": True, "event": "ready", "node_id": args.node_id, "host": args.host, "port": args.port})
    try:
        while not stop_requested:
            time.sleep(0.1)
    finally:
        node.stop()
    return 0


def _split_csv(raw: str) -> list[str]:
    return [item.strip() for item in raw.split(",") if item.strip()]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 -m raftkv.cli")
    sub = parser.add_subparsers(dest="command", required=True)

    p_serve = sub.add_parser("serve", help="Run a replicated KV cluster node")
    p_serve.add_argument("--node-id", required=True)
    p_serve.add_argument("--host", default="127.0.0.1")
    p_serve.add_argument("--port", type=int, required=True)
    p_serve.add_argument("--peers", required=True, help="node-1=http://...,node-2=http://...")
    p_serve.add_argument("--data-dir", required=True)
    p_serve.add_argument("--election-timeout-ms", type=int, default=200)
    p_serve.add_argument("--heartbeat-ms", type=int, default=50)
    p_serve.add_argument("--snapshot-threshold", type=int, default=20)

    p_put = sub.add_parser("put", help="Write key value")
    p_put.add_argument("--endpoints", required=True)
    p_put.add_argument("--key", required=True)
    p_put.add_argument("--value", required=True)
    p_put.add_argument("--request-id", default=None)

    p_get = sub.add_parser("get", help="Read key value")
    p_get.add_argument("--endpoints", required=True)
    p_get.add_argument("--key", required=True)

    p_incr = sub.add_parser("incr", help="Atomically increment integer counter")
    p_incr.add_argument("--endpoints", required=True)
    p_incr.add_argument("--key", required=True)
    p_incr.add_argument("--delta", type=int, default=1)
    p_incr.add_argument("--request-id", default=None)

    p_cas = sub.add_parser("cas", help="Atomic compare-and-swap")
    p_cas.add_argument("--endpoints", required=True)
    p_cas.add_argument("--key", required=True)
    p_cas.add_argument("--expected", default=None)
    p_cas.add_argument("--expected-missing", action="store_true")
    p_cas.add_argument("--value", required=True)
    p_cas.add_argument("--request-id", default=None)

    p_del = sub.add_parser("delete", help="Delete key")
    p_del.add_argument("--endpoints", required=True)
    p_del.add_argument("--key", required=True)
    p_del.add_argument("--request-id", default=None)

    p_status = sub.add_parser("status", help="Fetch status from all endpoints")
    p_status.add_argument("--endpoints", required=True)

    p_snap = sub.add_parser("snapshot", help="Trigger snapshot compaction on a node")
    p_snap.add_argument("--endpoint", required=True)

    p_audit = sub.add_parser("audit", help="Audit cluster consistency and on-disk integrity")
    p_audit.add_argument("--endpoints", required=True)
    p_audit.add_argument("--data-dirs", default="")

    args = parser.parse_args(argv)
    if args.command == "serve":
        return _cmd_serve(args)
    if args.command == "put":
        res = ClusterClient(_split_csv(args.endpoints)).put(
            args.key, args.value, request_id=args.request_id
        )
        _emit(res)
        return 0
    if args.command == "get":
        res = ClusterClient(_split_csv(args.endpoints)).get(args.key)
        _emit(res)
        return 0
    if args.command == "incr":
        res = ClusterClient(_split_csv(args.endpoints)).incr(
            args.key, delta=args.delta, request_id=args.request_id
        )
        _emit(res)
        return 0
    if args.command == "cas":
        exp = None if args.expected_missing else args.expected
        res = ClusterClient(_split_csv(args.endpoints)).cas(
            args.key, exp, args.value, request_id=args.request_id
        )
        _emit(res)
        return 0
    if args.command == "delete":
        res = ClusterClient(_split_csv(args.endpoints)).delete(
            args.key, request_id=args.request_id
        )
        _emit(res)
        return 0
    if args.command == "status":
        _emit({"nodes": ClusterClient(_split_csv(args.endpoints)).status_all()})
        return 0
    if args.command == "snapshot":
        res = ClusterClient([args.endpoint]).trigger_snapshot(args.endpoint)
        _emit(res)
        return 0
    if args.command == "audit":
        dirs = _split_csv(args.data_dirs) if args.data_dirs else None
        rep = audit_cluster(_split_csv(args.endpoints), data_dirs=dirs)
        _emit(rep.to_dict())
        return 0 if rep.ok else 1
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

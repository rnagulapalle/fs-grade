"""Consensus node engine and HTTP/JSON API server."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler
import json
import os
from pathlib import Path
import random
import threading
import time
from typing import Any
from urllib.parse import unquote, urlparse

from .protocol import LogEntry
from .snapshot import SnapshotData
from .state_machine import KVStateMachine
from .storage import NodeStorage, PersistentMeta
from .transport import ReusableThreadingHTTPServer, http_json_request


class RaftNode:
    """Replicated KV consensus node communicating over TCP/HTTP."""

    def __init__(
        self,
        *,
        node_id: str,
        host: str,
        port: int,
        peers: dict[str, str],
        data_dir: str | Path,
        election_timeout_ms: int = 200,
        heartbeat_ms: int = 50,
        snapshot_threshold: int = 20,
    ) -> None:
        self.node_id = node_id
        self.host = host
        self.port = int(port)
        self.all_peers: dict[str, str] = {k: v.rstrip("/") for k, v in peers.items()}
        if self.node_id not in self.all_peers:
            self.all_peers[self.node_id] = f"http://{self.host}:{self.port}"
        self.remote_peers: dict[str, str] = {
            pid: url for pid, url in self.all_peers.items() if pid != self.node_id
        }
        self.cluster_size = len(self.remote_peers) + 1
        self.quorum = self.cluster_size // 2 + 1

        self.election_timeout_ms = max(60, int(election_timeout_ms))
        self.heartbeat_ms = max(15, int(heartbeat_ms))
        self.snapshot_threshold = max(1, int(snapshot_threshold))

        self.storage = NodeStorage(data_dir)
        self.state_machine = KVStateMachine()

        self._lock = threading.RLock()
        self._commit_cond = threading.Condition(self._lock)
        self._read_cond = threading.Condition(self._lock)
        self._stop_event = threading.Event()
        self._rng = random.Random(f"{node_id}:{os.getpid()}:{time.time_ns()}")

        # Durable state loaded from disk
        meta, snap, wal_entries = self.storage.load_all()
        self.current_term: int = meta.current_term
        self.voted_for: str | None = meta.voted_for
        self.snapshot_index: int = meta.snapshot_index
        self.snapshot_term: int = meta.snapshot_term
        self._snapshot: SnapshotData | None = snap
        self.log: list[LogEntry] = list(wal_entries)

        if snap is not None:
            self.state_machine.restore_snapshot(snap)

        # Volatile consensus state
        self.role: str = "follower"
        self.leader_id: str | None = None
        self.commit_index: int = self.snapshot_index
        self.last_applied: int = self.snapshot_index
        self._leader_noop_index: int = 0
        self._applied_results: dict[int, dict[str, Any]] = {}

        # Leader replication tracking
        self.peer_next: dict[str, int] = {}
        self.peer_match: dict[str, int] = {}
        self._read_round: int = 0
        self._peer_ack_round: dict[str, int] = {pid: 0 for pid in self.remote_peers}
        self._peer_wake: dict[str, threading.Event] = {
            pid: threading.Event() for pid in self.remote_peers
        }

        self._election_deadline: float = time.monotonic() + self._next_election_delay()
        self._server: ReusableThreadingHTTPServer | None = None
        self._threads: list[threading.Thread] = []

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    def start(self) -> None:
        node = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:
                return

            def _read_json(self) -> dict[str, Any]:
                length = int(self.headers.get("Content-Length", "0") or "0")
                if length <= 0:
                    return {}
                raw = self.rfile.read(length)
                if not raw:
                    return {}
                data = json.loads(raw.decode("utf-8"))
                if not isinstance(data, dict):
                    raise ValueError("body must be JSON object")
                return data

            def _send_json(self, status: int, body: dict[str, Any]) -> None:
                raw = json.dumps(body, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:
                parsed = urlparse(self.path)
                path = parsed.path
                try:
                    if path == "/v1/status":
                        self._send_json(200, node.get_status())
                        return
                    if path == "/v1/state":
                        self._send_json(200, node.get_state_dump())
                        return
                    if path.startswith("/v1/kv/"):
                        key = unquote(path[len("/v1/kv/") :])
                        if not key or "/" in key:
                            self._send_json(400, {"ok": False, "error": "invalid_key"})
                            return
                        status, payload = node.handle_client_get(key)
                        self._send_json(status, payload)
                        return
                    self._send_json(404, {"ok": False, "error": "not_found"})
                except Exception as exc:
                    self._send_json(500, {"ok": False, "error": str(exc)})

            def do_PUT(self) -> None:
                parsed = urlparse(self.path)
                path = parsed.path
                try:
                    if path.startswith("/v1/kv/"):
                        key = unquote(path[len("/v1/kv/") :])
                        if not key or "/" in key:
                            self._send_json(400, {"ok": False, "error": "invalid_key"})
                            return
                        body = self._read_json()
                        req_id = body.get("request_id") or self.headers.get("X-Request-Id")
                        if "value" not in body:
                            self._send_json(400, {"ok": False, "error": "missing_value"})
                            return
                        status, payload = node.handle_client_command(
                            {"op": "put", "key": key, "value": str(body["value"]), "request_id": req_id}
                        )
                        self._send_json(status, payload)
                        return
                    self._send_json(404, {"ok": False, "error": "not_found"})
                except Exception as exc:
                    self._send_json(400, {"ok": False, "error": str(exc)})

            def do_DELETE(self) -> None:
                parsed = urlparse(self.path)
                path = parsed.path
                try:
                    if path.startswith("/v1/kv/"):
                        key = unquote(path[len("/v1/kv/") :])
                        if not key or "/" in key:
                            self._send_json(400, {"ok": False, "error": "invalid_key"})
                            return
                        body = self._read_json()
                        req_id = body.get("request_id") or self.headers.get("X-Request-Id")
                        status, payload = node.handle_client_command(
                            {"op": "delete", "key": key, "request_id": req_id}
                        )
                        self._send_json(status, payload)
                        return
                    self._send_json(404, {"ok": False, "error": "not_found"})
                except Exception as exc:
                    self._send_json(400, {"ok": False, "error": str(exc)})

            def do_POST(self) -> None:
                parsed = urlparse(self.path)
                path = parsed.path
                try:
                    body = self._read_json()
                    if path == "/raft/request_vote":
                        self._send_json(200, node.handle_request_vote(body))
                        return
                    if path == "/raft/append_entries":
                        self._send_json(200, node.handle_append_entries(body))
                        return
                    if path == "/raft/transfer_snapshot":
                        self._send_json(200, node.handle_transfer_snapshot(body))
                        return
                    if path == "/v1/snapshot":
                        self._send_json(200, node.trigger_snapshot())
                        return
                    if path.startswith("/v1/kv/") and path.endswith("/incr"):
                        key = unquote(path[len("/v1/kv/") : -len("/incr")])
                        if not key or "/" in key:
                            self._send_json(400, {"ok": False, "error": "invalid_key"})
                            return
                        delta = int(body.get("delta", 1))
                        req_id = body.get("request_id") or self.headers.get("X-Request-Id")
                        status, payload = node.handle_client_command(
                            {"op": "incr", "key": key, "delta": delta, "request_id": req_id}
                        )
                        self._send_json(status, payload)
                        return
                    if path.startswith("/v1/kv/") and path.endswith("/cas"):
                        key = unquote(path[len("/v1/kv/") : -len("/cas")])
                        if not key or "/" in key:
                            self._send_json(400, {"ok": False, "error": "invalid_key"})
                            return
                        if "value" not in body:
                            self._send_json(400, {"ok": False, "error": "missing_value"})
                            return
                        expected = body.get("expected", None)
                        if expected is not None:
                            expected = str(expected)
                        req_id = body.get("request_id") or self.headers.get("X-Request-Id")
                        status, payload = node.handle_client_command(
                            {
                                "op": "cas",
                                "key": key,
                                "expected": expected,
                                "value": str(body["value"]),
                                "request_id": req_id,
                            }
                        )
                        self._send_json(status, payload)
                        return
                    self._send_json(404, {"ok": False, "error": "not_found"})
                except Exception as exc:
                    self._send_json(400, {"ok": False, "error": str(exc)})

        self._server = ReusableThreadingHTTPServer((self.host, self.port), Handler)
        self._server.timeout = 0.2

        srv_thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.1},
            name=f"{self.node_id}-http",
            daemon=True,
        )
        srv_thread.start()
        self._threads.append(srv_thread)

        el_thread = threading.Thread(
            target=self._election_loop,
            name=f"{self.node_id}-election",
            daemon=True,
        )
        el_thread.start()
        self._threads.append(el_thread)

        for pid in sorted(self.remote_peers):
            pth = threading.Thread(
                target=self._peer_replication_loop,
                args=(pid,),
                name=f"{self.node_id}-rep-{pid}",
                daemon=True,
            )
            pth.start()
            self._threads.append(pth)

    def stop(self) -> None:
        self._stop_event.set()
        for ev in self._peer_wake.values():
            ev.set()
        with self._lock:
            self._commit_cond.notify_all()
            self._read_cond.notify_all()
        if self._server is not None:
            try:
                self._server.shutdown()
            except Exception:
                pass
            try:
                self._server.server_close()
            except Exception:
                pass
        for th in self._threads:
            th.join(timeout=1.0)

    # ------------------------------------------------------------------
    # Internal log & persistence helpers (caller holds self._lock)
    # ------------------------------------------------------------------
    def _next_election_delay(self) -> float:
        base = self.election_timeout_ms / 1000.0
        return self._rng.uniform(base, base * 2.0)

    def _reset_election_deadline_locked(self) -> None:
        self._election_deadline = time.monotonic() + self._next_election_delay()

    def _persist_meta_locked(self) -> None:
        self.storage.save_meta(
            PersistentMeta(
                current_term=self.current_term,
                voted_for=self.voted_for,
                snapshot_index=self.snapshot_index,
                snapshot_term=self.snapshot_term,
            )
        )

    def _last_log_index_locked(self) -> int:
        if self.log:
            return self.log[-1].index
        return self.snapshot_index

    def _last_log_term_locked(self) -> int:
        if self.log:
            return self.log[-1].term
        return self.snapshot_term

    def _entry_at_locked(self, index: int) -> LogEntry | None:
        if index <= self.snapshot_index:
            return None
        pos = index - self.snapshot_index - 1
        if 0 <= pos < len(self.log):
            return self.log[pos]
        return None

    def _term_at_locked(self, index: int) -> int | None:
        if index == 0:
            return 0
        if index == self.snapshot_index:
            return self.snapshot_term
        entry = self._entry_at_locked(index)
        return entry.term if entry is not None else None

    def _become_follower_locked(self, new_term: int, *, leader_id: str | None = None) -> None:
        term_changed = new_term > self.current_term
        if term_changed:
            self.current_term = new_term
            self.voted_for = None
            self._persist_meta_locked()
        self.role = "follower"
        if leader_id is not None:
            self.leader_id = leader_id
        elif term_changed:
            self.leader_id = None
        self._reset_election_deadline_locked()
        self._commit_cond.notify_all()
        self._read_cond.notify_all()

    def _wake_all_peers(self) -> None:
        for ev in self._peer_wake.values():
            ev.set()

    def _apply_committed_locked(self) -> None:
        while self.last_applied < self.commit_index:
            next_idx = self.last_applied + 1
            entry = self._entry_at_locked(next_idx)
            if entry is None:
                break
            res = self.state_machine.apply(entry.index, entry.term, entry.command)
            self.last_applied = entry.index
            self._applied_results[entry.index] = res
            # Prune old cached apply results (session table retains client request_id results)
            if len(self._applied_results) > 400:
                cutoff = self.last_applied - 200
                for old_idx in [k for k in self._applied_results if k < cutoff]:
                    self._applied_results.pop(old_idx, None)
        if self.last_applied - self.snapshot_index >= self.snapshot_threshold:
            self._compact_locked()
        self._commit_cond.notify_all()
        self._read_cond.notify_all()

    def _compact_locked(self) -> None:
        if self.last_applied <= self.snapshot_index:
            return
        snap_idx = self.last_applied
        snap_term = self._term_at_locked(snap_idx)
        if snap_term is None:
            return
        snap = self.state_machine.create_snapshot(snap_idx, snap_term)
        # Durable order: snapshot -> wal -> meta
        self.storage.save_snapshot(snap)
        remaining = [e for e in self.log if e.index > snap_idx]
        self.storage.rewrite_wal(remaining)
        self.snapshot_index = snap_idx
        self.snapshot_term = snap_term
        self._snapshot = snap
        self.log = remaining
        self._persist_meta_locked()

    def _advance_commit_index_locked(self) -> None:
        if self.role != "leader":
            return
        last_idx = self._last_log_index_locked()
        for idx in range(last_idx, self.commit_index, -1):
            term = self._term_at_locked(idx)
            if term != self.current_term:
                continue
            replicated = 1 + sum(1 for m in self.peer_match.values() if m >= idx)
            if replicated >= self.quorum:
                self.commit_index = idx
                self._apply_committed_locked()
                break

    def _not_leader_payload_locked(self) -> tuple[int, dict[str, Any]]:
        lid = self.leader_id
        lurl = self.all_peers.get(lid) if lid else None
        return 409, {
            "ok": False,
            "error": "not_leader",
            "leader_id": lid,
            "leader_url": lurl,
            "term": self.current_term,
        }

    # ------------------------------------------------------------------
    # Election & replication background loops
    # ------------------------------------------------------------------
    def _election_loop(self) -> None:
        while not self._stop_event.is_set():
            with self._lock:
                role = self.role
                deadline = self._election_deadline
            now = time.monotonic()
            if role == "leader":
                self._stop_event.wait(0.05)
                continue
            if now < deadline:
                self._stop_event.wait(min(0.03, deadline - now))
                continue
            self._run_election()

    def _run_election(self) -> None:
        with self._lock:
            if self.role == "leader" or self._stop_event.is_set():
                return
            self.role = "candidate"
            self.current_term += 1
            self.voted_for = self.node_id
            self.leader_id = None
            self._persist_meta_locked()
            self._reset_election_deadline_locked()

            term = self.current_term
            last_idx = self._last_log_index_locked()
            last_term = self._last_log_term_locked()
            peers = list(self.remote_peers.items())

        if self.cluster_size == 1:
            with self._lock:
                if self.role == "candidate" and self.current_term == term:
                    self._become_leader_locked()
            return

        votes = 1
        vote_lock = threading.Lock()
        done = threading.Event()

        def ask_peer(pid: str, url: str) -> None:
            nonlocal votes
            if self._stop_event.is_set() or done.is_set():
                return
            try:
                status, resp = http_json_request(
                    url,
                    "POST",
                    "/raft/request_vote",
                    {
                        "term": term,
                        "candidate_id": self.node_id,
                        "last_log_index": last_idx,
                        "last_log_term": last_term,
                    },
                    timeout=0.35,
                )
            except Exception:
                return
            if status != 200:
                return
            resp_term = int(resp.get("term", 0))
            if resp_term > term:
                with self._lock:
                    if resp_term > self.current_term:
                        self._become_follower_locked(resp_term)
                done.set()
                return
            if resp.get("vote_granted") is True and resp_term == term:
                with vote_lock:
                    votes += 1
                    won = votes >= self.quorum
                if won:
                    with self._lock:
                        if self.role == "candidate" and self.current_term == term:
                            self._become_leader_locked()
                    done.set()

        threads = [
            threading.Thread(target=ask_peer, args=(pid, url), daemon=True)
            for pid, url in peers
        ]
        for th in threads:
            th.start()
        done.wait(timeout=min(0.4, self.election_timeout_ms / 1000.0))

    def _become_leader_locked(self) -> None:
        self.role = "leader"
        self.leader_id = self.node_id
        # Append a current-term no-op entry to seal prior terms and enable linearizable reads.
        noop_idx = self._last_log_index_locked() + 1
        noop_entry = LogEntry(index=noop_idx, term=self.current_term, command={"op": "noop"})
        self.log.append(noop_entry)
        self.storage.append_wal([noop_entry])
        self._leader_noop_index = noop_idx

        next_idx = noop_idx
        self.peer_next = {pid: next_idx for pid in self.remote_peers}
        self.peer_match = {pid: 0 for pid in self.remote_peers}
        self._read_round += 1
        self._peer_ack_round = {pid: 0 for pid in self.remote_peers}
        if self.cluster_size == 1:
            self._advance_commit_index_locked()
        self._wake_all_peers()

    def _peer_replication_loop(self, pid: str) -> None:
        url = self.remote_peers[pid]
        ev = self._peer_wake[pid]
        hb_sec = self.heartbeat_ms / 1000.0

        while not self._stop_event.is_set():
            ev.wait(timeout=hb_sec)
            ev.clear()
            if self._stop_event.is_set():
                break

            with self._lock:
                if self.role != "leader":
                    continue
                term = self.current_term
                round_id = self._read_round
                nxt = self.peer_next.get(pid, self._last_log_index_locked() + 1)

                if nxt <= self.snapshot_index and self._snapshot is not None:
                    snap_payload = {
                        "term": term,
                        "leader_id": self.node_id,
                        "last_included_index": self._snapshot.last_included_index,
                        "last_included_term": self._snapshot.last_included_term,
                        "kv": self._snapshot.kv,
                        "sessions": self._snapshot.sessions,
                    }
                    mode = "snapshot"
                    ae_payload = None
                    sent_last_idx = self._snapshot.last_included_index
                else:
                    mode = "append"
                    prev_index = max(0, nxt - 1)
                    prev_term = self._term_at_locked(prev_index)
                    if prev_term is None:
                        # Snapshot advanced while peer lagged
                        if self._snapshot is not None:
                            snap_payload = {
                                "term": term,
                                "leader_id": self.node_id,
                                "last_included_index": self._snapshot.last_included_index,
                                "last_included_term": self._snapshot.last_included_term,
                                "kv": self._snapshot.kv,
                                "sessions": self._snapshot.sessions,
                            }
                            mode = "snapshot"
                            ae_payload = None
                            sent_last_idx = self._snapshot.last_included_index
                        else:
                            continue
                    else:
                        start_pos = max(0, nxt - self.snapshot_index - 1)
                        batch = self.log[start_pos : start_pos + 128]
                        ae_payload = {
                            "term": term,
                            "leader_id": self.node_id,
                            "prev_index": prev_index,
                            "prev_term": prev_term,
                            "entries": [e.to_dict() for e in batch],
                            "leader_commit": self.commit_index,
                        }
                        snap_payload = None
                        sent_last_idx = batch[-1].index if batch else prev_index

            try:
                if mode == "snapshot":
                    assert snap_payload is not None
                    status, resp = http_json_request(
                        url, "POST", "/raft/transfer_snapshot", snap_payload, timeout=0.6
                    )
                else:
                    assert ae_payload is not None
                    status, resp = http_json_request(
                        url, "POST", "/raft/append_entries", ae_payload, timeout=0.3
                    )
            except Exception:
                continue

            if status != 200:
                continue

            resp_term = int(resp.get("term", 0))
            with self._lock:
                if resp_term > self.current_term:
                    self._become_follower_locked(resp_term)
                    continue
                if self.role != "leader" or self.current_term != term:
                    continue

                if resp_term == term:
                    if round_id > self._peer_ack_round.get(pid, 0):
                        self._peer_ack_round[pid] = round_id
                        self._read_cond.notify_all()

                if mode == "snapshot":
                    if resp.get("success") is True:
                        self.peer_match[pid] = max(self.peer_match.get(pid, 0), sent_last_idx)
                        self.peer_next[pid] = max(self.peer_next.get(pid, 1), sent_last_idx + 1)
                        self._advance_commit_index_locked()
                        if self.peer_next[pid] <= self._last_log_index_locked():
                            ev.set()
                else:
                    if resp.get("success") is True:
                        match_idx = int(resp.get("match_index", sent_last_idx))
                        self.peer_match[pid] = max(self.peer_match.get(pid, 0), match_idx)
                        self.peer_next[pid] = max(self.peer_next.get(pid, 1), match_idx + 1)
                        self._advance_commit_index_locked()
                        if self.peer_next[pid] <= self._last_log_index_locked():
                            ev.set()
                    else:
                        c_term = resp.get("conflict_term")
                        c_idx = resp.get("conflict_index")
                        if c_term is not None:
                            # Find last entry in leader's log with conflict_term
                            last_with_term = None
                            for entry in reversed(self.log):
                                if entry.term == int(c_term):
                                    last_with_term = entry.index
                                    break
                            if last_with_term is not None:
                                self.peer_next[pid] = last_with_term + 1
                            elif c_idx is not None:
                                self.peer_next[pid] = max(1, int(c_idx))
                            else:
                                self.peer_next[pid] = max(1, nxt - 1)
                        elif c_idx is not None:
                            self.peer_next[pid] = max(1, int(c_idx))
                        else:
                            self.peer_next[pid] = max(1, nxt - 1)
                        ev.set()

    # ------------------------------------------------------------------
    # Peer RPC Handlers
    # ------------------------------------------------------------------
    def handle_request_vote(self, req: dict[str, Any]) -> dict[str, Any]:
        req_term = int(req.get("term", 0))
        candidate_id = str(req.get("candidate_id", ""))
        cand_last_idx = int(req.get("last_log_index", 0))
        cand_last_term = int(req.get("last_log_term", 0))

        with self._lock:
            if req_term < self.current_term:
                return {"term": self.current_term, "vote_granted": False}
            if req_term > self.current_term:
                self._become_follower_locked(req_term)

            my_last_term = self._last_log_term_locked()
            my_last_idx = self._last_log_index_locked()
            up_to_date = (cand_last_term > my_last_term) or (
                cand_last_term == my_last_term and cand_last_idx >= my_last_idx
            )
            can_vote = self.voted_for is None or self.voted_for == candidate_id

            if can_vote and up_to_date:
                self.voted_for = candidate_id
                self._persist_meta_locked()
                self._reset_election_deadline_locked()
                return {"term": self.current_term, "vote_granted": True}
            return {"term": self.current_term, "vote_granted": False}

    def handle_append_entries(self, req: dict[str, Any]) -> dict[str, Any]:
        req_term = int(req.get("term", 0))
        leader_id = str(req.get("leader_id", ""))
        prev_index = int(req.get("prev_index", 0))
        prev_term = int(req.get("prev_term", 0))
        raw_entries = req.get("entries", [])
        leader_commit = int(req.get("leader_commit", 0))

        with self._lock:
            if req_term < self.current_term:
                return {
                    "term": self.current_term,
                    "success": False,
                    "match_index": self._last_log_index_locked(),
                    "conflict_index": None,
                    "conflict_term": None,
                }

            if req_term > self.current_term or self.role != "follower":
                self._become_follower_locked(req_term, leader_id=leader_id)
            else:
                self.leader_id = leader_id
                self._reset_election_deadline_locked()

            # Check prev_index / prev_term consistency
            if prev_index < self.snapshot_index:
                return {
                    "term": self.current_term,
                    "success": False,
                    "match_index": self.snapshot_index,
                    "conflict_index": self.snapshot_index + 1,
                    "conflict_term": None,
                }

            last_idx = self._last_log_index_locked()
            if prev_index > last_idx:
                return {
                    "term": self.current_term,
                    "success": False,
                    "match_index": last_idx,
                    "conflict_index": last_idx + 1,
                    "conflict_term": None,
                }

            local_prev_term = self._term_at_locked(prev_index)
            if local_prev_term != prev_term:
                # Find first index in log with local_prev_term
                first_idx = prev_index
                for entry in self.log:
                    if entry.term == local_prev_term:
                        first_idx = entry.index
                        break
                return {
                    "term": self.current_term,
                    "success": False,
                    "match_index": self.snapshot_index,
                    "conflict_index": first_idx,
                    "conflict_term": local_prev_term,
                }

            # Merge incoming entries: truncate conflicting suffix, append new entries
            incoming = [LogEntry.from_dict(e) for e in raw_entries]
            truncated = False
            appended: list[LogEntry] = []
            for entry in incoming:
                if entry.index <= self.snapshot_index:
                    continue
                existing = self._entry_at_locked(entry.index)
                if existing is not None:
                    if existing.term != entry.term:
                        cut_pos = entry.index - self.snapshot_index - 1
                        self.log = self.log[:cut_pos]
                        truncated = True
                        self.log.append(entry)
                        appended.append(entry)
                else:
                    self.log.append(entry)
                    appended.append(entry)

            if truncated:
                self.storage.rewrite_wal(self.log)
            elif appended:
                self.storage.append_wal(appended)

            last_matched = incoming[-1].index if incoming else prev_index
            if leader_commit > self.commit_index:
                new_commit = min(leader_commit, last_matched)
                if new_commit > self.commit_index:
                    self.commit_index = new_commit
                    self._apply_committed_locked()

            return {
                "term": self.current_term,
                "success": True,
                "match_index": last_matched,
                "conflict_index": None,
                "conflict_term": None,
            }

    def handle_transfer_snapshot(self, req: dict[str, Any]) -> dict[str, Any]:
        req_term = int(req.get("term", 0))
        leader_id = str(req.get("leader_id", ""))
        last_inc_idx = int(req.get("last_included_index", 0))
        last_inc_term = int(req.get("last_included_term", 0))
        kv = req.get("kv", {})
        sessions = req.get("sessions", {})

        with self._lock:
            if req_term < self.current_term:
                return {
                    "term": self.current_term,
                    "success": False,
                    "last_included_index": self.snapshot_index,
                }

            if req_term > self.current_term or self.role != "follower":
                self._become_follower_locked(req_term, leader_id=leader_id)
            else:
                self.leader_id = leader_id
                self._reset_election_deadline_locked()

            if last_inc_idx <= self.snapshot_index:
                return {
                    "term": self.current_term,
                    "success": True,
                    "last_included_index": self.snapshot_index,
                }

            snap = SnapshotData(
                last_included_index=last_inc_idx,
                last_included_term=last_inc_term,
                kv=kv,
                sessions=sessions,
            )

            # Retain trailing log entries only if an entry matches (last_inc_idx, last_inc_term)
            existing = self._entry_at_locked(last_inc_idx)
            if existing is not None and existing.term == last_inc_term:
                remaining = [e for e in self.log if e.index > last_inc_idx]
            else:
                remaining = []

            self.storage.save_snapshot(snap)
            self.storage.rewrite_wal(remaining)
            self.snapshot_index = last_inc_idx
            self.snapshot_term = last_inc_term
            self._snapshot = snap
            self.log = remaining
            self._persist_meta_locked()

            self.state_machine.restore_snapshot(snap)
            self.last_applied = max(self.last_applied, last_inc_idx)
            self.commit_index = max(self.commit_index, last_inc_idx)
            self._apply_committed_locked()

            return {
                "term": self.current_term,
                "success": True,
                "last_included_index": self.snapshot_index,
            }

    # ------------------------------------------------------------------
    # Client Handlers
    # ------------------------------------------------------------------
    def _confirm_quorum_leadership(self, expected_term: int, *, timeout: float = 1.2) -> tuple[bool, int, dict[str, Any] | None]:
        """Confirm current leadership with a majority quorum before serving linearizable reads."""
        if self.cluster_size == 1:
            return True, 200, None

        with self._lock:
            if self.role != "leader" or self.current_term != expected_term:
                status, payload = self._not_leader_payload_locked()
                return False, status, payload
            self._read_round += 1
            target_round = self._read_round
            self._wake_all_peers()

            deadline = time.monotonic() + timeout
            while True:
                if self.role != "leader" or self.current_term != expected_term:
                    status, payload = self._not_leader_payload_locked()
                    return False, status, payload
                acks = 1 + sum(
                    1 for pid in self.remote_peers if self._peer_ack_round.get(pid, 0) >= target_round
                )
                if acks >= self.quorum:
                    return True, 200, None
                rem = deadline - time.monotonic()
                if rem <= 0 or self._stop_event.is_set():
                    return False, 503, {"ok": False, "error": "quorum_unavailable", "term": self.current_term}
                self._read_cond.wait(timeout=min(0.05, rem))

    def handle_client_get(self, key: str, *, timeout: float = 1.5) -> tuple[int, dict[str, Any]]:
        deadline = time.monotonic() + timeout
        with self._lock:
            if self.role != "leader":
                return self._not_leader_payload_locked()
            term = self.current_term
            noop_idx = self._leader_noop_index
            self._wake_all_peers()

            # Ensure leader has committed an entry from its current term
            while self.commit_index < noop_idx:
                if self.role != "leader" or self.current_term != term:
                    return self._not_leader_payload_locked()
                rem = deadline - time.monotonic()
                if rem <= 0 or self._stop_event.is_set():
                    return 503, {"ok": False, "error": "quorum_unavailable", "term": self.current_term}
                self._commit_cond.wait(timeout=min(0.05, rem))

            read_target = self.commit_index

        rem_confirm = max(0.25, deadline - time.monotonic())
        ok, err_status, err_payload = self._confirm_quorum_leadership(term, timeout=min(1.0, rem_confirm))
        if not ok:
            assert err_payload is not None
            return err_status, err_payload

        with self._lock:
            while self.last_applied < read_target:
                if self.role != "leader" or self.current_term != term:
                    return self._not_leader_payload_locked()
                rem = deadline - time.monotonic()
                if rem <= 0 or self._stop_event.is_set():
                    return 503, {"ok": False, "error": "apply_timeout", "term": self.current_term}
                self._commit_cond.wait(timeout=min(0.05, rem))

            found, value, version = self.state_machine.get(key)
            return 200, {
                "ok": True,
                "key": key,
                "found": found,
                "value": value,
                "version": version,
                "index": self.last_applied,
                "term": term,
            }

    def handle_client_command(
        self, command: dict[str, Any], *, timeout: float = 2.5
    ) -> tuple[int, dict[str, Any]]:
        req_id = command.get("request_id") or None
        deadline = time.monotonic() + timeout

        with self._lock:
            if self.role != "leader":
                return self._not_leader_payload_locked()
            term = self.current_term
            cached = self.state_machine.get_session(req_id) if req_id else None

        if cached is not None:
            ok, err_status, err_payload = self._confirm_quorum_leadership(
                term, timeout=min(1.0, max(0.25, deadline - time.monotonic()))
            )
            if not ok:
                assert err_payload is not None
                return err_status, err_payload
            out = dict(cached)
            out["deduplicated"] = True
            return 200, out

        with self._lock:
            if self.role != "leader" or self.current_term != term:
                return self._not_leader_payload_locked()
            idx = self._last_log_index_locked() + 1
            entry = LogEntry(index=idx, term=term, command=dict(command))
            self.log.append(entry)
            self.storage.append_wal([entry])
            if self.cluster_size == 1:
                self._advance_commit_index_locked()
            self._wake_all_peers()

            while self.last_applied < idx:
                if self.role != "leader" or self.current_term != term:
                    return self._not_leader_payload_locked()
                rem = deadline - time.monotonic()
                if rem <= 0 or self._stop_event.is_set():
                    return 503, {"ok": False, "error": "commit_timeout", "term": self.current_term}
                self._commit_cond.wait(timeout=min(0.05, rem))

            result = self._applied_results.get(idx)
            if result is None and req_id:
                result = self.state_machine.get_session(req_id)
            if result is None:
                result = {"ok": True, "index": idx, "term": term, "deduplicated": False}
            return 200, dict(result)

    def trigger_snapshot(self) -> dict[str, Any]:
        with self._lock:
            self._compact_locked()
            return {
                "ok": True,
                "snapshot_index": self.snapshot_index,
                "snapshot_term": self.snapshot_term,
            }

    def get_status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "node_id": self.node_id,
                "role": self.role,
                "term": self.current_term,
                "leader_id": self.leader_id,
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
                "last_log_index": self._last_log_index_locked(),
                "last_log_term": self._last_log_term_locked(),
                "snapshot_index": self.snapshot_index,
                "snapshot_term": self.snapshot_term,
                "state_digest": self.state_machine.state_digest(),
                "key_count": self.state_machine.key_count(),
            }

    def get_state_dump(self) -> dict[str, Any]:
        with self._lock:
            return {
                "node_id": self.node_id,
                "role": self.role,
                "term": self.current_term,
                "leader_id": self.leader_id,
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
                "snapshot_index": self.snapshot_index,
                "snapshot_term": self.snapshot_term,
                "state_digest": self.state_machine.state_digest(),
                "kv": self.state_machine.kv_copy(),
            }

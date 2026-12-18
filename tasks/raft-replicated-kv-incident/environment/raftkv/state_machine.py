"""In-memory replicated KV state machine."""
from __future__ import annotations

from typing import Any

from .protocol import canonical_sha256
from .snapshot import SnapshotData


class KVStateMachine:
    """Deterministic key-value state machine."""

    def __init__(self) -> None:
        self._kv: dict[str, dict[str, Any]] = {}
        self.last_applied: int = 0

    def get(self, key: str) -> tuple[bool, str | None, int]:
        rec = self._kv.get(key)
        if rec is None:
            return False, None, 0
        return True, str(rec["value"]), int(rec["version"])

    def apply(self, index: int, term: int, command: dict[str, Any]) -> dict[str, Any]:
        op = command.get("op", "")
        if op == "noop":
            self.last_applied = max(self.last_applied, index)
            return {"ok": True, "op": "noop", "index": index, "term": term, "deduplicated": False}

        key = str(command.get("key", ""))
        if op == "put":
            value = str(command.get("value", ""))
            prev = self._kv.get(key)
            ver = (int(prev["version"]) + 1) if prev is not None else 1
            self._kv[key] = {"value": value, "version": ver}
            result: dict[str, Any] = {
                "ok": True,
                "key": key,
                "value": value,
                "version": ver,
                "index": index,
                "term": term,
                "deduplicated": False,
            }
        elif op == "incr":
            delta = int(command.get("delta", 1))
            prev = self._kv.get(key)
            if prev is None:
                cur_val = 0
                ver = 1
            else:
                try:
                    cur_val = int(prev["value"])
                except ValueError:
                    cur_val = 0
                ver = int(prev["version"]) + 1
            new_val = cur_val + delta
            self._kv[key] = {"value": str(new_val), "version": ver}
            result = {
                "ok": True,
                "key": key,
                "value": new_val,
                "version": ver,
                "index": index,
                "term": term,
                "deduplicated": False,
            }
        elif op == "cas":
            expected = command.get("expected", None)
            new_value = str(command.get("value", ""))
            prev = self._kv.get(key)
            cur_str = None if prev is None else str(prev["value"])
            cur_ver = 0 if prev is None else int(prev["version"])
            if cur_str == expected:
                ver = cur_ver + 1
                self._kv[key] = {"value": new_value, "version": ver}
                result = {
                    "ok": True,
                    "key": key,
                    "swapped": True,
                    "value": new_value,
                    "version": ver,
                    "index": index,
                    "term": term,
                    "deduplicated": False,
                }
            else:
                result = {
                    "ok": True,
                    "key": key,
                    "swapped": False,
                    "value": cur_str,
                    "version": cur_ver,
                    "index": index,
                    "term": term,
                    "deduplicated": False,
                }
        elif op == "delete":
            existed = key in self._kv
            self._kv.pop(key, None)
            result = {
                "ok": True,
                "key": key,
                "deleted": existed,
                "index": index,
                "term": term,
                "deduplicated": False,
            }
        else:
            result = {
                "ok": False,
                "error": f"unknown_op:{op}",
                "index": index,
                "term": term,
                "deduplicated": False,
            }

        self.last_applied = max(self.last_applied, index)
        return result

    def create_snapshot(self, last_included_index: int, last_included_term: int) -> SnapshotData:
        return SnapshotData(
            last_included_index=last_included_index,
            last_included_term=last_included_term,
            kv={k: {"value": str(v["value"]), "version": int(v["version"])} for k, v in self._kv.items()},
            sessions={},
        )

    def restore_snapshot(self, snap: SnapshotData) -> None:
        self._kv = {
            k: {"value": str(v["value"]), "version": int(v["version"])}
            for k, v in snap.kv.items()
        }
        self.last_applied = snap.last_included_index

    def kv_copy(self) -> dict[str, dict[str, Any]]:
        return {
            k: {"value": str(v["value"]), "version": int(v["version"])}
            for k, v in sorted(self._kv.items())
        }

    def key_count(self) -> int:
        return len(self._kv)

    def state_digest(self) -> str:
        return canonical_sha256(self.kv_copy())

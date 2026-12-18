"""Snapshot encoding and file helpers."""
from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

from .errors import StorageCorruptionError
from .protocol import canonical_json_bytes, crc32_bytes


@dataclass(frozen=True)
class SnapshotData:
    last_included_index: int
    last_included_term: int
    kv: dict[str, dict[str, Any]]
    sessions: dict[str, dict[str, Any]]

    def core_dict(self) -> dict[str, Any]:
        return {
            "last_included_index": int(self.last_included_index),
            "last_included_term": int(self.last_included_term),
            "kv": {
                str(k): {"value": str(v["value"]), "version": int(v["version"])}
                for k, v in sorted(self.kv.items())
            },
            "sessions": {
                str(rid): dict(res)
                for rid, res in sorted(self.sessions.items())
            },
        }

    def compute_crc32(self) -> int:
        return crc32_bytes(canonical_json_bytes(self.core_dict()))

    def to_envelope(self) -> dict[str, Any]:
        core = self.core_dict()
        core["crc32"] = self.compute_crc32()
        return core

    @classmethod
    def from_envelope(cls, data: dict[str, Any]) -> SnapshotData:
        if not isinstance(data, dict):
            raise StorageCorruptionError("snapshot payload is not a JSON object")
        return cls(
            last_included_index=int(data.get("last_included_index", 0)),
            last_included_term=int(data.get("last_included_term", 0)),
            kv={
                str(k): {"value": str(v["value"]), "version": int(v["version"])}
                for k, v in data.get("kv", {}).items()
            },
            sessions={str(rid): dict(res) for rid, res in data.get("sessions", {}).items()},
        )


def save_snapshot_file(path: Path, snap: SnapshotData) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(snap.to_envelope(), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    path.write_text(raw, encoding="utf-8")


def load_snapshot(path: Path) -> SnapshotData | None:
    if not path.is_file():
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    return SnapshotData.from_envelope(data)

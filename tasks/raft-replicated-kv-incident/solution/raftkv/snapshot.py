"""Durable snapshot encoding, CRC32 verification, and atomic persistence."""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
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
        for req in ("last_included_index", "last_included_term", "kv", "sessions", "crc32"):
            if req not in data:
                raise StorageCorruptionError(f"snapshot missing required field {req!r}")
        try:
            snap = cls(
                last_included_index=int(data["last_included_index"]),
                last_included_term=int(data["last_included_term"]),
                kv={
                    str(k): {"value": str(v["value"]), "version": int(v["version"])}
                    for k, v in data["kv"].items()
                },
                sessions={str(rid): dict(res) for rid, res in data["sessions"].items()},
            )
            stored_crc = int(data["crc32"])
        except Exception as exc:
            raise StorageCorruptionError(f"malformed snapshot structure: {exc}") from exc
        if snap.last_included_index < 0 or snap.last_included_term < 0:
            raise StorageCorruptionError("snapshot index/term must be non-negative")
        calc_crc = snap.compute_crc32()
        if stored_crc != calc_crc:
            raise StorageCorruptionError(
                f"snapshot CRC mismatch: stored={stored_crc:#x} calc={calc_crc:#x}"
            )
        return snap


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def save_snapshot_atomic(path: Path, snap: SnapshotData) -> None:
    """Persist snapshot.json atomically with fsync + directory fsync."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f"{path.name}.tmp"
    raw = json.dumps(snap.to_envelope(), sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    with open(tmp_path, "wb") as fh:
        fh.write(raw)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, path)
    _fsync_dir(path.parent)


def load_snapshot(path: Path) -> SnapshotData | None:
    """Load and CRC32-verify snapshot.json if present."""
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise StorageCorruptionError(f"failed to parse {path.name}: {exc}") from exc
    return SnapshotData.from_envelope(data)

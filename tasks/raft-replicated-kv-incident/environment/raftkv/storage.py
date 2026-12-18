"""Per-node storage manager for metadata, log frames, and snapshots."""
from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

from .protocol import LogEntry, pack_wal_entry, unpack_wal_stream
from .snapshot import SnapshotData, load_snapshot, save_snapshot_file


@dataclass(frozen=True)
class PersistentMeta:
    current_term: int = 0
    voted_for: str | None = None
    snapshot_index: int = 0
    snapshot_term: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "current_term": int(self.current_term),
            "voted_for": self.voted_for,
            "snapshot_index": int(self.snapshot_index),
            "snapshot_term": int(self.snapshot_term),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PersistentMeta:
        return cls(
            current_term=int(data.get("current_term", 0)),
            voted_for=data.get("voted_for"),
            snapshot_index=int(data.get("snapshot_index", 0)),
            snapshot_term=int(data.get("snapshot_term", 0)),
        )


class NodeStorage:
    """Disk persistence manager for a cluster node."""

    def __init__(self, data_dir: str | Path) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.meta_path = self.data_dir / "meta.json"
        self.wal_path = self.data_dir / "raft.wal"
        self.snapshot_path = self.data_dir / "snapshot.json"

    def save_meta(self, meta: PersistentMeta) -> None:
        self.meta_path.write_text(
            json.dumps(meta.to_dict(), sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )

    def write_wal(self, entries: list[LogEntry]) -> None:
        buf = b"".join(pack_wal_entry(e) for e in entries)
        self.wal_path.write_bytes(buf)

    def save_snapshot(self, snap: SnapshotData) -> None:
        save_snapshot_file(self.snapshot_path, snap)

    def load_all(self) -> tuple[PersistentMeta, SnapshotData | None, list[LogEntry]]:
        if self.meta_path.is_file():
            meta = PersistentMeta.from_dict(json.loads(self.meta_path.read_text(encoding="utf-8")))
        else:
            meta = PersistentMeta()
            self.save_meta(meta)

        snap = load_snapshot(self.snapshot_path)
        entries: list[LogEntry] = []
        if self.wal_path.is_file():
            raw = self.wal_path.read_bytes()
            if raw:
                entries = unpack_wal_stream(raw, allow_truncated_tail=True)
        else:
            self.wal_path.write_bytes(b"")
        return meta, snap, entries

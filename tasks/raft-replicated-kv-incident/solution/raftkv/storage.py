"""Durable per-node Raft storage (meta.json, framed CRC32 raft.wal, atomic snapshot.json)."""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
from typing import Any

from .errors import StorageCorruptionError
from .protocol import LogEntry, pack_wal_entry, unpack_wal_stream
from .snapshot import SnapshotData, load_snapshot, save_snapshot_atomic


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
        if not isinstance(data, dict):
            raise StorageCorruptionError("meta.json is not a JSON object")
        for req in ("current_term", "voted_for", "snapshot_index", "snapshot_term"):
            if req not in data:
                raise StorageCorruptionError(f"meta.json missing key {req!r}")
        try:
            ct = int(data["current_term"])
            vf = None if data["voted_for"] is None else str(data["voted_for"])
            si = int(data["snapshot_index"])
            st = int(data["snapshot_term"])
        except Exception as exc:
            raise StorageCorruptionError(f"malformed meta.json: {exc}") from exc
        if ct < 0 or si < 0 or st < 0:
            raise StorageCorruptionError("meta.json contains negative term or index")
        return cls(current_term=ct, voted_for=vf, snapshot_index=si, snapshot_term=st)


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


class NodeStorage:
    """Crash-safe disk storage for a single Raft node."""

    def __init__(self, data_dir: str | Path) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.meta_path = self.data_dir / "meta.json"
        self.wal_path = self.data_dir / "raft.wal"
        self.snapshot_path = self.data_dir / "snapshot.json"

    def save_meta(self, meta: PersistentMeta) -> None:
        tmp_path = self.data_dir / "meta.json.tmp"
        raw = (json.dumps(meta.to_dict(), sort_keys=True, indent=2) + "\n").encode("utf-8")
        with open(tmp_path, "wb") as fh:
            fh.write(raw)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, self.meta_path)
        _fsync_dir(self.data_dir)

    def append_wal(self, entries: list[LogEntry]) -> None:
        if not entries:
            return
        buf = b"".join(pack_wal_entry(e) for e in entries)
        with open(self.wal_path, "ab") as fh:
            fh.write(buf)
            fh.flush()
            os.fsync(fh.fileno())
        _fsync_dir(self.data_dir)

    def rewrite_wal(self, entries: list[LogEntry]) -> None:
        tmp_path = self.data_dir / "raft.wal.tmp"
        buf = b"".join(pack_wal_entry(e) for e in entries)
        with open(tmp_path, "wb") as fh:
            fh.write(buf)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, self.wal_path)
        _fsync_dir(self.data_dir)

    def save_snapshot(self, snap: SnapshotData) -> None:
        save_snapshot_atomic(self.snapshot_path, snap)

    def load_all(self) -> tuple[PersistentMeta, SnapshotData | None, list[LogEntry]]:
        """Load persisted metadata, snapshot, and WAL entries from disk."""
        for tmp_name in ("meta.json.tmp", "raft.wal.tmp", "snapshot.json.tmp"):
            tp = self.data_dir / tmp_name
            if tp.is_file():
                try:
                    tp.unlink()
                except OSError:
                    pass

        if self.meta_path.is_file():
            try:
                meta = PersistentMeta.from_dict(json.loads(self.meta_path.read_text(encoding="utf-8")))
            except StorageCorruptionError:
                raise
            except Exception as exc:
                raise StorageCorruptionError(f"failed to parse meta.json: {exc}") from exc
        else:
            meta = PersistentMeta()
            self.save_meta(meta)

        snap = load_snapshot(self.snapshot_path)
        if snap is not None and snap.last_included_index > meta.snapshot_index:
            meta = PersistentMeta(
                current_term=max(meta.current_term, snap.last_included_term),
                voted_for=meta.voted_for,
                snapshot_index=snap.last_included_index,
                snapshot_term=snap.last_included_term,
            )
            self.save_meta(meta)

        entries: list[LogEntry] = []
        if self.wal_path.is_file():
            raw = self.wal_path.read_bytes()
            if raw:
                entries = unpack_wal_stream(raw, allow_truncated_tail=True)

        # Keep only entries strictly after the installed snapshot and ensure monotonic order.
        filtered = [e for e in entries if e.index > meta.snapshot_index]
        dedup: dict[int, LogEntry] = {}
        for e in filtered:
            dedup[e.index] = e
        ordered = [dedup[k] for k in sorted(dedup)]

        # If a torn tail or duplicate/covered entry existed, normalize the WAL cleanly.
        expected_bytes = b"".join(pack_wal_entry(e) for e in ordered)
        if not self.wal_path.is_file() or self.wal_path.read_bytes() != expected_bytes:
            self.rewrite_wal(ordered)

        return meta, snap, ordered


def verify_node_storage(data_dir: str | Path) -> tuple[bool, list[str]]:
    """Read-only strict integrity verification of a node's on-disk files."""
    root = Path(data_dir)
    errors: list[str] = []
    if not root.is_dir():
        return False, [f"data directory does not exist: {root}"]

    meta_path = root / "meta.json"
    wal_path = root / "raft.wal"
    snap_path = root / "snapshot.json"

    meta: PersistentMeta | None = None
    if not meta_path.is_file():
        errors.append("missing meta.json")
    else:
        try:
            meta = PersistentMeta.from_dict(json.loads(meta_path.read_text(encoding="utf-8")))
        except Exception as exc:
            errors.append(f"meta.json invalid: {exc}")

    snap: SnapshotData | None = None
    if snap_path.is_file():
        try:
            snap = load_snapshot(snap_path)
        except Exception as exc:
            errors.append(f"snapshot.json invalid: {exc}")
    elif meta is not None and meta.snapshot_index > 0:
        errors.append(f"meta.json references snapshot_index={meta.snapshot_index} but snapshot.json is missing")

    if meta is not None and snap is not None:
        if snap.last_included_index != meta.snapshot_index or snap.last_included_term != meta.snapshot_term:
            errors.append(
                f"meta/snapshot mismatch: meta=({meta.snapshot_index},{meta.snapshot_term}) "
                f"snapshot=({snap.last_included_index},{snap.last_included_term})"
            )

    if wal_path.is_file():
        try:
            raw = wal_path.read_bytes()
            entries = unpack_wal_stream(raw, allow_truncated_tail=False) if raw else []
            expected_start = (meta.snapshot_index + 1) if meta is not None else 1
            for offset, entry in enumerate(entries):
                want_idx = expected_start + offset
                if entry.index != want_idx:
                    errors.append(
                        f"raft.wal index discontinuity at pos {offset}: expected {want_idx}, got {entry.index}"
                    )
                    break
        except Exception as exc:
            errors.append(f"raft.wal invalid: {exc}")

    return len(errors) == 0, errors

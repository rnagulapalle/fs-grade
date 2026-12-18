"""Core key-value storage engine and transaction handles."""
from __future__ import annotations

from pathlib import Path
import threading
from typing import Any

from .compactor import run_compaction
from .errors import ReadOnlyError, TransactionClosedError
from .format import (
    ENTRY_DEL,
    ENTRY_PUT,
    MANIFEST_FILENAME,
    parse_wal_id,
    validate_key,
    validate_value,
    wal_filename,
)
from .manifest import Manifest, init_manifest, load_manifest, save_manifest
from .mvcc import RangePredicate, VersionStore
from .segment import SegmentEntry, read_segment, write_segment
from .wal import append_tx_frames, replay_wal


class Transaction:
    """Transaction handle for kvwal."""

    def __init__(self, engine: KVEngine, *, snapshot_seq: int, read_only: bool) -> None:
        self._engine = engine
        self.snapshot_seq = snapshot_seq
        self.read_only = read_only
        self._closed = False
        self._writes: dict[str, tuple[int, bytes]] = {}

    def _ensure_open(self) -> None:
        if self._closed:
            raise TransactionClosedError("transaction is already closed")

    def get(self, key: str) -> bytes | None:
        self._ensure_open()
        validate_key(key)
        if key in self._writes:
            kind, val = self._writes[key]
            return val if kind == ENTRY_PUT else None
        return self._engine._read_current(key)

    def scan(
        self,
        prefix: str = "",
        *,
        start: str | None = None,
        end: str | None = None,
    ) -> list[tuple[str, bytes]]:
        self._ensure_open()
        pred = RangePredicate(prefix=prefix, start=start, end=end)
        base = self._engine._scan_current(pred)
        for k, (kind, val) in self._writes.items():
            if not pred.matches(k):
                continue
            if kind == ENTRY_PUT:
                base[k] = val
            else:
                base.pop(k, None)
        return sorted(base.items(), key=lambda kv: kv[0])

    def put(self, key: str, value: bytes) -> None:
        self._ensure_open()
        if self.read_only:
            raise ReadOnlyError("cannot put inside a read-only transaction")
        validate_key(key)
        raw = validate_value(value)
        self._writes[key] = (ENTRY_PUT, raw)

    def delete(self, key: str) -> None:
        self._ensure_open()
        if self.read_only:
            raise ReadOnlyError("cannot delete inside a read-only transaction")
        validate_key(key)
        self._writes[key] = (ENTRY_DEL, b"")

    def commit(self) -> int:
        self._ensure_open()
        if self.read_only or not self._writes:
            self._closed = True
            return self.snapshot_seq
        try:
            seq = self._engine._commit_tx(self)
        finally:
            self._closed = True
        return seq

    def abort(self) -> None:
        self._closed = True
        self._writes.clear()

    def __enter__(self) -> Transaction:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if not self._closed:
            self.abort()


class KVEngine:
    """Binary WAL + segmented SSTable key-value engine."""

    def __init__(self, data_dir: str | Path) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._store = VersionStore()
        self._manifest: Manifest | None = None
        self._next_seq: int = 1
        self._closed = False

        with self._lock:
            if not (self.data_dir / MANIFEST_FILENAME).exists():
                self._manifest = init_manifest(self.data_dir)
            self._load_locked()

    def _load_locked(self) -> None:
        manifest = load_manifest(self.data_dir)
        self._manifest = manifest
        metas_and_entries = [
            (meta, read_segment(self.data_dir / meta.filename)) for meta in manifest.segments
        ]
        self._store.clear()
        self._store.load_segments(metas_and_entries)

        wal_path = self.data_dir / manifest.active_wal
        if not wal_path.exists():
            wal_path.write_bytes(b"")
        wal_entries, _frames = replay_wal(wal_path)
        self._store.apply_entries(wal_entries)
        self._next_seq = max(manifest.next_seq, self._store.max_seq() + 1)

    def begin(self, *, read_only: bool = False) -> Transaction:
        if self._closed:
            raise RuntimeError("engine is closed")
        with self._lock:
            return Transaction(self, snapshot_seq=self._next_seq - 1, read_only=read_only)

    def _read_current(self, key: str) -> bytes | None:
        with self._lock:
            return self._store.get_latest(key)

    def _scan_current(self, pred: RangePredicate) -> dict[str, bytes]:
        with self._lock:
            return self._store.scan_latest(pred)

    def _commit_tx(self, tx: Transaction) -> int:
        with self._lock:
            assert self._manifest is not None
            commit_seq = self._next_seq
            self._next_seq += 1
            ops = [(kind, k, val) for k, (kind, val) in sorted(tx._writes.items())]
            wal_path = self.data_dir / self._manifest.active_wal
            append_tx_frames(wal_path, commit_seq, commit_seq, ops)
            self._store.apply_entries(
                [SegmentEntry(key=k, seq=commit_seq, kind=kind, value=val) for kind, k, val in ops]
            )
            return commit_seq

    def get(self, key: str) -> bytes | None:
        with self.begin(read_only=True) as tx:
            return tx.get(key)

    def scan(
        self,
        prefix: str = "",
        *,
        start: str | None = None,
        end: str | None = None,
    ) -> list[tuple[str, bytes]]:
        with self.begin(read_only=True) as tx:
            return tx.scan(prefix=prefix, start=start, end=end)

    def put(self, key: str, value: bytes) -> int:
        with self.begin(read_only=False) as tx:
            tx.put(key, value)
            return tx.commit()

    def delete(self, key: str) -> int:
        with self.begin(read_only=False) as tx:
            tx.delete(key)
            return tx.commit()

    def flush(self) -> str | None:
        if self._closed:
            raise RuntimeError("engine is closed")
        with self._lock:
            assert self._manifest is not None
            mem_entries = self._store.mem_all_entries()
            if not mem_entries:
                return None

            seg_id = self._manifest.next_seg_id
            meta = write_segment(self.data_dir, seg_id, mem_entries)

            old_wal = self._manifest.active_wal
            new_wal_id = max(parse_wal_id(old_wal) + 1, seg_id + 1)
            new_wal_name = wal_filename(new_wal_id)
            (self.data_dir / new_wal_name).write_bytes(b"")

            new_manifest = Manifest(
                version=self._manifest.version,
                next_seq=max(self._next_seq, meta.max_seq + 1),
                next_seg_id=seg_id + 1,
                active_wal=new_wal_name,
                segments=[*self._manifest.segments, meta],
            )
            save_manifest(self.data_dir, new_manifest)
            old_wal_path = self.data_dir / old_wal
            if old_wal_path.exists():
                old_wal_path.unlink()

            self._load_locked()
            return meta.filename

    def compact(
        self,
        *,
        segment_ids: list[int] | None = None,
        max_segments: int | None = None,
    ) -> str | None:
        if self._closed:
            raise RuntimeError("engine is closed")
        with self._lock:
            assert self._manifest is not None
            _, new_filename = run_compaction(
                self.data_dir,
                self._manifest,
                segment_ids=segment_ids,
                max_segments=max_segments,
            )
            self._load_locked()
            return new_filename

    def manifest_info(self) -> dict[str, Any]:
        with self._lock:
            assert self._manifest is not None
            return self._manifest.to_dict()

    def close(self) -> None:
        self._closed = True

    def __enter__(self) -> KVEngine:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

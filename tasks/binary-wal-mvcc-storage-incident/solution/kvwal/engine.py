"""Transactional MVCC storage engine with cross-process locking and crash recovery."""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import itertools
import os
from pathlib import Path
import threading
from typing import Any, Iterator

from .compactor import run_compaction
from .errors import ConflictError, ReadOnlyError, TransactionClosedError
from .format import (
    ENTRY_DEL,
    ENTRY_PUT,
    MANIFEST_FILENAME,
    fsync_dir,
    parse_wal_id,
    validate_key,
    validate_value,
    wal_filename,
)
from .manifest import (
    Manifest,
    cleanup_orphan_files,
    init_manifest,
    load_manifest,
    save_manifest_atomic,
)
from .mvcc import RangePredicate, VersionStore
from .segment import SegmentEntry, read_segment, write_segment_atomic
from .wal import (
    append_wal_durable,
    encode_tx_frames,
    scan_wal,
    truncate_wal_durable,
)

# Per-canonical-path in-process lock & active snapshot registry.
_GLOBAL_GUARD = threading.Lock()
_PATH_LOCKS: dict[str, threading.Lock] = {}
_PROCESS_SNAPSHOTS: dict[str, dict[int, int]] = {}
_SNAP_TOKEN_COUNTER = itertools.count(1)


def _get_path_lock(dir_key: str) -> threading.Lock:
    with _GLOBAL_GUARD:
        lk = _PATH_LOCKS.get(dir_key)
        if lk is None:
            lk = threading.Lock()
            _PATH_LOCKS[dir_key] = lk
        return lk


def _register_process_snapshot(dir_key: str, token: int, seq: int) -> None:
    with _GLOBAL_GUARD:
        _PROCESS_SNAPSHOTS.setdefault(dir_key, {})[token] = seq


def _unregister_process_snapshot(dir_key: str, token: int) -> None:
    with _GLOBAL_GUARD:
        bucket = _PROCESS_SNAPSHOTS.get(dir_key)
        if bucket is not None:
            bucket.pop(token, None)


def _min_process_snapshot(dir_key: str) -> int | None:
    with _GLOBAL_GUARD:
        bucket = _PROCESS_SNAPSHOTS.get(dir_key)
        if not bucket:
            return None
        return min(bucket.values())


class Transaction:
    """Snapshot-isolated, strictly serializable transaction handle."""

    def __init__(
        self,
        engine: KVEngine,
        *,
        snapshot_seq: int,
        read_only: bool,
        snap_token: int,
        snap_fd: int | None,
        snap_path: Path | None,
    ) -> None:
        self._engine = engine
        self.snapshot_seq = snapshot_seq
        self.read_only = read_only
        self._snap_token = snap_token
        self._snap_fd = snap_fd
        self._snap_path = snap_path
        self._closed = False
        self._writes: dict[str, tuple[int, bytes]] = {}
        self._read_keys: set[str] = set()
        self._read_ranges: list[RangePredicate] = []

    def _ensure_open(self) -> None:
        if self._closed:
            raise TransactionClosedError("transaction is already closed")

    def _release_snapshot(self) -> None:
        if self._snap_token >= 0:
            _unregister_process_snapshot(self._engine._dir_key, self._snap_token)
            self._engine._owned_txs.discard(self)
            self._snap_token = -1
        if self._snap_path is not None:
            try:
                self._snap_path.unlink(missing_ok=True)
            except OSError:
                pass
            self._snap_path = None
        if self._snap_fd is not None:
            try:
                fcntl.flock(self._snap_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(self._snap_fd)
            except OSError:
                pass
            self._snap_fd = None

    def get(self, key: str) -> bytes | None:
        self._ensure_open()
        validate_key(key)
        if key in self._writes:
            kind, val = self._writes[key]
            return val if kind == ENTRY_PUT else None
        self._read_keys.add(key)
        return self._engine._read_at(key, self.snapshot_seq)

    def scan(
        self,
        prefix: str = "",
        *,
        start: str | None = None,
        end: str | None = None,
    ) -> list[tuple[str, bytes]]:
        self._ensure_open()
        pred = RangePredicate(prefix=prefix, start=start, end=end)
        self._read_ranges.append(pred)
        base = self._engine._scan_at(pred, self.snapshot_seq)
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
            self._release_snapshot()
            return self.snapshot_seq
        try:
            seq = self._engine._commit_tx(self)
        finally:
            self._closed = True
            self._release_snapshot()
        return seq

    def abort(self) -> None:
        if not self._closed:
            self._closed = True
            self._writes.clear()
        self._release_snapshot()

    def __enter__(self) -> Transaction:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if not self._closed:
            self.abort()


class KVEngine:
    """Crash-consistent binary WAL + segmented SSTable + MVCC key-value engine."""

    def __init__(self, data_dir: str | Path) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._dir_key = str(self.data_dir.resolve())
        self._thread_lock = _get_path_lock(self._dir_key)
        self._lock_path = self.data_dir / ".kvwal.lock"
        self._snap_dir = self.data_dir / ".snapshots"
        self._store = VersionStore()
        self._manifest: Manifest | None = None
        self._next_seq: int = 1
        self._wal_offset: int = 0
        self._manifest_raw: bytes | None = None
        self._wal_ino: int | None = None
        self._owned_txs: set[Transaction] = set()
        self._closed = False

        with self._exclusive_lock():
            manifest_path = self.data_dir / MANIFEST_FILENAME
            if not manifest_path.exists():
                self._manifest = init_manifest(self.data_dir)
            self._full_reload_locked(cleanup_orphans=True)

    @contextmanager
    def _exclusive_lock(self) -> Iterator[None]:
        with self._thread_lock:
            fd = os.open(str(self._lock_path), os.O_CREAT | os.O_RDWR, 0o644)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def _read_manifest_raw(self) -> bytes:
        return (self.data_dir / MANIFEST_FILENAME).read_bytes()

    def _full_reload_locked(self, *, cleanup_orphans: bool = False) -> None:
        self._manifest_raw = self._read_manifest_raw()
        manifest = load_manifest(self.data_dir)
        self._manifest = manifest

        if cleanup_orphans:
            cleanup_orphan_files(self.data_dir, manifest)

        metas_and_entries: list[tuple[Any, list[SegmentEntry]]] = []
        for meta in manifest.segments:
            entries = read_segment(self.data_dir / meta.filename, expected_meta=meta)
            metas_and_entries.append((meta, entries))

        self._store.clear()
        self._store.load_segments(metas_and_entries)

        wal_path = self.data_dir / manifest.active_wal
        if not wal_path.exists():
            fd = os.open(str(wal_path), os.O_WRONLY | os.O_CREAT, 0o644)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            fsync_dir(self.data_dir)

        scan = scan_wal(wal_path, start_offset=0, strict=False)
        if scan.had_torn_tail:
            truncate_wal_durable(wal_path, scan.valid_end_offset)

        for tx in scan.committed_txs:
            self._store.apply_entries(
                [SegmentEntry(key=k, seq=tx.seq, kind=kind, value=val) for kind, k, val in tx.ops]
            )

        wal_st = wal_path.stat()
        self._wal_ino = wal_st.st_ino
        self._wal_offset = scan.valid_end_offset
        self._next_seq = max(manifest.next_seq, self._store.max_seq() + 1)

    def _sync_from_disk_locked(self) -> None:
        assert self._manifest is not None
        cur_raw = self._read_manifest_raw()
        if cur_raw != self._manifest_raw:
            self._full_reload_locked(cleanup_orphans=False)
            return

        wal_path = self.data_dir / self._manifest.active_wal
        if not wal_path.exists():
            self._full_reload_locked(cleanup_orphans=False)
            return

        st = wal_path.stat()
        if st.st_ino != self._wal_ino or st.st_size < self._wal_offset:
            self._full_reload_locked(cleanup_orphans=False)
            return

        if st.st_size > self._wal_offset:
            scan = scan_wal(wal_path, start_offset=self._wal_offset, strict=False)
            if scan.had_torn_tail:
                truncate_wal_durable(wal_path, scan.valid_end_offset)
            for tx in scan.committed_txs:
                self._store.apply_entries(
                    [SegmentEntry(key=k, seq=tx.seq, kind=kind, value=val) for kind, k, val in tx.ops]
                )
            self._wal_offset = scan.valid_end_offset
            self._next_seq = max(self._next_seq, self._store.max_seq() + 1)

    def _min_active_snapshot_seq_locked(self) -> int | None:
        min_seq = _min_process_snapshot(self._dir_key)
        my_pid = os.getpid()
        if self._snap_dir.is_dir():
            for entry in list(self._snap_dir.iterdir()):
                name = entry.name
                if not name.startswith("s-"):
                    continue
                parts = name.split("-")
                if len(parts) != 4:
                    continue
                try:
                    seq_val = int(parts[1])
                    pid_val = int(parts[2])
                except ValueError:
                    continue
                if pid_val == my_pid:
                    # Already accounted for in _PROCESS_SNAPSHOTS
                    continue
                # Probe lock held by foreign process; if unlocked, foreign process crashed.
                try:
                    fd = os.open(str(entry), os.O_RDWR)
                except OSError:
                    continue
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    if min_seq is None or seq_val < min_seq:
                        min_seq = seq_val
                else:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                    try:
                        entry.unlink(missing_ok=True)
                    except OSError:
                        pass
                finally:
                    os.close(fd)
        return min_seq

    def _create_snapshot_lockfile(self, seq: int, token: int) -> tuple[int | None, Path | None]:
        self._snap_dir.mkdir(parents=True, exist_ok=True)
        path = self._snap_dir / f"s-{seq:016d}-{os.getpid()}-{token}"
        fd = os.open(str(path), os.O_CREAT | os.O_RDWR, 0o644)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fd, path

    def begin(self, *, read_only: bool = False) -> Transaction:
        if self._closed:
            raise RuntimeError("engine is closed")
        with self._exclusive_lock():
            self._sync_from_disk_locked()
            snapshot_seq = self._next_seq - 1
            token = next(_SNAP_TOKEN_COUNTER)
            _register_process_snapshot(self._dir_key, token, snapshot_seq)
            snap_fd, snap_path = self._create_snapshot_lockfile(snapshot_seq, token)
            tx = Transaction(
                self,
                snapshot_seq=snapshot_seq,
                read_only=read_only,
                snap_token=token,
                snap_fd=snap_fd,
                snap_path=snap_path,
            )
            self._owned_txs.add(tx)
            return tx

    def _read_at(self, key: str, snapshot_seq: int) -> bytes | None:
        with self._exclusive_lock():
            self._sync_from_disk_locked()
            return self._store.get_at(key, snapshot_seq)

    def _scan_at(self, pred: RangePredicate, snapshot_seq: int) -> dict[str, bytes]:
        with self._exclusive_lock():
            self._sync_from_disk_locked()
            return self._store.scan_at(pred, snapshot_seq)

    def _commit_tx(self, tx: Transaction) -> int:
        with self._exclusive_lock():
            self._sync_from_disk_locked()
            assert self._manifest is not None

            conflict = self._store.validate_serializable(
                tx.snapshot_seq,
                tx._read_keys,
                tx._read_ranges,
                set(tx._writes.keys()),
            )
            if conflict is not None:
                raise ConflictError(conflict)

            commit_seq = self._next_seq
            tx_id = commit_seq
            ops = [(kind, k, val) for k, (kind, val) in sorted(tx._writes.items())]
            wal_bytes = encode_tx_frames(tx_id, commit_seq, ops)
            wal_path = self.data_dir / self._manifest.active_wal
            new_size = append_wal_durable(wal_path, wal_bytes)

            self._store.apply_entries(
                [SegmentEntry(key=k, seq=commit_seq, kind=kind, value=val) for kind, k, val in ops]
            )
            self._wal_offset = new_size
            self._next_seq = commit_seq + 1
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
        with self._exclusive_lock():
            self._sync_from_disk_locked()
            assert self._manifest is not None
            mem_entries = self._store.mem_all_entries()
            if not mem_entries:
                return None

            seg_id = self._manifest.next_seg_id
            meta = write_segment_atomic(self.data_dir, seg_id, mem_entries)

            old_wal_name = self._manifest.active_wal
            new_wal_id = max(parse_wal_id(old_wal_name) + 1, seg_id + 1)
            new_wal_name = wal_filename(new_wal_id)
            new_wal_path = self.data_dir / new_wal_name
            fd = os.open(str(new_wal_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            fsync_dir(self.data_dir)

            new_manifest = Manifest(
                version=self._manifest.version,
                next_seq=max(self._next_seq, meta.max_seq + 1),
                next_seg_id=seg_id + 1,
                active_wal=new_wal_name,
                segments=[*self._manifest.segments, meta],
            )
            save_manifest_atomic(self.data_dir, new_manifest)

            try:
                (self.data_dir / old_wal_name).unlink(missing_ok=True)
            except OSError:
                pass
            fsync_dir(self.data_dir)

            self._full_reload_locked(cleanup_orphans=False)
            return meta.filename

    def compact(
        self,
        *,
        segment_ids: list[int] | None = None,
        max_segments: int | None = None,
    ) -> str | None:
        if self._closed:
            raise RuntimeError("engine is closed")
        with self._exclusive_lock():
            self._sync_from_disk_locked()
            assert self._manifest is not None
            min_snap = self._min_active_snapshot_seq_locked()
            _, new_filename = run_compaction(
                self.data_dir,
                self._manifest,
                segment_ids=segment_ids,
                max_segments=max_segments,
                min_snapshot_seq=min_snap,
            )
            self._full_reload_locked(cleanup_orphans=False)
            return new_filename

    def manifest_info(self) -> dict[str, Any]:
        with self._exclusive_lock():
            self._sync_from_disk_locked()
            assert self._manifest is not None
            return self._manifest.to_dict()

    def close(self) -> None:
        if self._closed:
            return
        for tx in list(self._owned_txs):
            tx.abort()
        self._closed = True

    def __enter__(self) -> KVEngine:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

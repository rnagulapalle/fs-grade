"""Manifest persistence, atomic replacement, and orphan file cleanup."""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import threading
from typing import Any

from .errors import CorruptionError
from .format import (
    MANIFEST_FILENAME,
    MANIFEST_VERSION,
    fsync_dir,
    wal_filename,
)


@dataclass(frozen=True)
class SegmentMeta:
    id: int
    filename: str
    min_seq: int
    max_seq: int
    entry_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "filename": self.filename,
            "min_seq": self.min_seq,
            "max_seq": self.max_seq,
            "entry_count": self.entry_count,
        }

    @classmethod
    def from_dict(cls, raw: Any) -> SegmentMeta:
        if not isinstance(raw, dict):
            raise CorruptionError("segment metadata entry must be a JSON object")
        try:
            seg_id = raw["id"]
            filename = raw["filename"]
            min_seq = raw["min_seq"]
            max_seq = raw["max_seq"]
            entry_count = raw["entry_count"]
        except KeyError as exc:
            raise CorruptionError(f"missing segment metadata field: {exc}") from exc
        if (
            not isinstance(seg_id, int)
            or isinstance(seg_id, bool)
            or seg_id < 1
            or not isinstance(filename, str)
            or not filename
            or not isinstance(min_seq, int)
            or isinstance(min_seq, bool)
            or min_seq < 0
            or not isinstance(max_seq, int)
            or isinstance(max_seq, bool)
            or max_seq < 0
            or not isinstance(entry_count, int)
            or isinstance(entry_count, bool)
            or entry_count < 0
        ):
            raise CorruptionError(f"invalid segment metadata values: {raw!r}")
        if entry_count > 0 and (min_seq < 1 or max_seq < min_seq):
            raise CorruptionError(f"invalid segment seq bounds: {raw!r}")
        return cls(
            id=seg_id,
            filename=filename,
            min_seq=min_seq,
            max_seq=max_seq,
            entry_count=entry_count,
        )


@dataclass
class Manifest:
    version: int
    next_seq: int
    next_seg_id: int
    active_wal: str
    segments: list[SegmentMeta]

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "next_seq": self.next_seq,
            "next_seg_id": self.next_seg_id,
            "active_wal": self.active_wal,
            "segments": [s.to_dict() for s in self.segments],
        }

    @classmethod
    def from_dict(cls, raw: Any) -> Manifest:
        if not isinstance(raw, dict):
            raise CorruptionError("MANIFEST root must be a JSON object")
        try:
            version = raw["version"]
            next_seq = raw["next_seq"]
            next_seg_id = raw["next_seg_id"]
            active_wal = raw["active_wal"]
            raw_segs = raw["segments"]
        except KeyError as exc:
            raise CorruptionError(f"MANIFEST missing required field: {exc}") from exc

        if version != MANIFEST_VERSION:
            raise CorruptionError(f"unsupported MANIFEST version: {version!r}")
        if not isinstance(next_seq, int) or isinstance(next_seq, bool) or next_seq < 1:
            raise CorruptionError(f"invalid MANIFEST next_seq: {next_seq!r}")
        if not isinstance(next_seg_id, int) or isinstance(next_seg_id, bool) or next_seg_id < 1:
            raise CorruptionError(f"invalid MANIFEST next_seg_id: {next_seg_id!r}")
        if not isinstance(active_wal, str) or not active_wal:
            raise CorruptionError(f"invalid MANIFEST active_wal: {active_wal!r}")
        if not isinstance(raw_segs, list):
            raise CorruptionError("MANIFEST segments must be a list")

        segs = [SegmentMeta.from_dict(item) for item in raw_segs]
        prev_id = 0
        for s in segs:
            if s.id <= prev_id:
                raise CorruptionError(f"MANIFEST segment IDs not strictly ascending: {s.id} <= {prev_id}")
            if s.id >= next_seg_id:
                raise CorruptionError(f"MANIFEST segment ID {s.id} >= next_seg_id {next_seg_id}")
            prev_id = s.id

        return cls(
            version=version,
            next_seq=next_seq,
            next_seg_id=next_seg_id,
            active_wal=active_wal,
            segments=segs,
        )


def load_manifest(data_dir: Path) -> Manifest:
    path = data_dir / MANIFEST_FILENAME
    if not path.is_file():
        raise CorruptionError(f"MANIFEST file missing in {data_dir}")
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise CorruptionError(f"failed to parse MANIFEST JSON: {exc}") from exc
    return Manifest.from_dict(raw)


def save_manifest_atomic(data_dir: Path, manifest: Manifest) -> None:
    payload = (json.dumps(manifest.to_dict(), indent=2, sort_keys=True) + "\n").encode("utf-8")
    tmp_name = f"{MANIFEST_FILENAME}.{os.getpid()}.{threading.get_ident()}.tmp"
    tmp_path = data_dir / tmp_name
    target = data_dir / MANIFEST_FILENAME
    fd = os.open(str(tmp_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        view = memoryview(payload)
        written = 0
        while written < len(payload):
            n = os.write(fd, view[written:])
            written += n
        os.fsync(fd)
    except BaseException:
        try:
            os.close(fd)
        except OSError:
            pass
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    else:
        os.close(fd)

    os.replace(tmp_path, target)
    fsync_dir(data_dir)


def init_manifest(data_dir: Path) -> Manifest:
    data_dir.mkdir(parents=True, exist_ok=True)
    active_wal = wal_filename(1)
    wal_path = data_dir / active_wal
    if not wal_path.exists():
        fd = os.open(str(wal_path), os.O_WRONLY | os.O_CREAT, 0o644)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        fsync_dir(data_dir)
    manifest = Manifest(
        version=MANIFEST_VERSION,
        next_seq=1,
        next_seg_id=1,
        active_wal=active_wal,
        segments=[],
    )
    save_manifest_atomic(data_dir, manifest)
    return manifest


def cleanup_orphan_files(data_dir: Path, manifest: Manifest) -> list[str]:
    """Remove leftover temporary files and unreferenced segments/WALs safely after recovery."""
    referenced_segs = {s.filename for s in manifest.segments}
    removed: list[str] = []
    for entry in sorted(data_dir.iterdir()):
        if not entry.is_file():
            continue
        name = entry.name
        if name == MANIFEST_FILENAME or name == manifest.active_wal or name in referenced_segs:
            continue
        if name == ".kvwal.lock":
            continue
        is_tmp = name.endswith(".tmp")
        is_orphan_seg = name.startswith("seg-") and name.endswith(".sst")
        is_orphan_wal = name.startswith("wal-") and name.endswith(".log")
        if is_tmp or is_orphan_seg or is_orphan_wal:
            try:
                entry.unlink()
                removed.append(name)
            except OSError:
                pass
    if removed:
        fsync_dir(data_dir)
    return removed

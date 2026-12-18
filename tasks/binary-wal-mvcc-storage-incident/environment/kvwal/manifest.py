"""Manifest metadata persistence."""
from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

from .errors import CorruptionError
from .format import MANIFEST_FILENAME, MANIFEST_VERSION, wal_filename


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
    def from_dict(cls, raw: dict[str, Any]) -> SegmentMeta:
        return cls(
            id=int(raw["id"]),
            filename=str(raw["filename"]),
            min_seq=int(raw["min_seq"]),
            max_seq=int(raw["max_seq"]),
            entry_count=int(raw["entry_count"]),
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
    def from_dict(cls, raw: dict[str, Any]) -> Manifest:
        return cls(
            version=int(raw["version"]),
            next_seq=int(raw["next_seq"]),
            next_seg_id=int(raw["next_seg_id"]),
            active_wal=str(raw["active_wal"]),
            segments=[SegmentMeta.from_dict(s) for s in raw.get("segments", [])],
        )


def load_manifest(data_dir: Path) -> Manifest:
    path = data_dir / MANIFEST_FILENAME
    if not path.is_file():
        raise CorruptionError(f"MANIFEST file missing in {data_dir}")
    raw = json.loads(path.read_text(encoding="utf-8"))
    return Manifest.from_dict(raw)


def save_manifest(data_dir: Path, manifest: Manifest) -> None:
    path = data_dir / MANIFEST_FILENAME
    with path.open("w", encoding="utf-8") as fh:
        fh.write(json.dumps(manifest.to_dict(), indent=2, sort_keys=True) + "\n")


def init_manifest(data_dir: Path) -> Manifest:
    data_dir.mkdir(parents=True, exist_ok=True)
    active_wal = wal_filename(1)
    wal_path = data_dir / active_wal
    if not wal_path.exists():
        wal_path.write_bytes(b"")
    manifest = Manifest(
        version=MANIFEST_VERSION,
        next_seq=1,
        next_seg_id=1,
        active_wal=active_wal,
        segments=[],
    )
    save_manifest(data_dir, manifest)
    return manifest

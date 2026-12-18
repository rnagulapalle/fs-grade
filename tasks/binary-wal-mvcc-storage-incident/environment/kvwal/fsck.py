"""Basic manifest and file presence checker for kvwal data directories."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .manifest import load_manifest


@dataclass
class VerifyReport:
    ok: bool
    manifest_ok: bool
    segments_checked: int = 0
    wal_frames_checked: int = 0
    corrupted_segments: list[str] = field(default_factory=list)
    corrupted_wal_files: list[str] = field(default_factory=list)
    manifest_errors: list[str] = field(default_factory=list)
    orphan_files: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "manifest_ok": self.manifest_ok,
            "segments_checked": self.segments_checked,
            "wal_frames_checked": self.wal_frames_checked,
            "corrupted_segments": list(self.corrupted_segments),
            "corrupted_wal_files": list(self.corrupted_wal_files),
            "manifest_errors": list(self.manifest_errors),
            "orphan_files": list(self.orphan_files),
            "errors": list(self.errors),
        }


def verify_data_dir(data_dir: str | Path) -> VerifyReport:
    root = Path(data_dir)
    if not root.is_dir():
        msg = f"data directory not found: {root}"
        return VerifyReport(ok=False, manifest_ok=False, manifest_errors=[msg], errors=[msg])

    try:
        manifest = load_manifest(root)
    except Exception as exc:
        msg = str(exc)
        return VerifyReport(ok=False, manifest_ok=False, manifest_errors=[msg], errors=[msg])

    errors: list[str] = []
    manifest_errors: list[str] = []
    corrupted_segments: list[str] = []
    corrupted_wal_files: list[str] = []

    for meta in manifest.segments:
        if not (root / meta.filename).is_file():
            msg = f"missing segment file: {meta.filename}"
            manifest_errors.append(msg)
            corrupted_segments.append(meta.filename)
            errors.append(msg)

    if not (root / manifest.active_wal).is_file():
        msg = f"missing active WAL file: {manifest.active_wal}"
        manifest_errors.append(msg)
        corrupted_wal_files.append(manifest.active_wal)
        errors.append(msg)

    ok = len(errors) == 0
    return VerifyReport(
        ok=ok,
        manifest_ok=len(manifest_errors) == 0,
        segments_checked=len(manifest.segments),
        wal_frames_checked=0,
        corrupted_segments=corrupted_segments,
        corrupted_wal_files=corrupted_wal_files,
        manifest_errors=manifest_errors,
        orphan_files=[],
        errors=errors,
    )

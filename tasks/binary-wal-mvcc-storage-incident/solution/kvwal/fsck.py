"""Independent read-only binary integrity checker for kvwal data directories."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .errors import CorruptionError
from .format import MANIFEST_FILENAME
from .manifest import Manifest, load_manifest
from .segment import validate_segment_file
from .wal import scan_wal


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
        msg = f"data directory does not exist: {root}"
        return VerifyReport(ok=False, manifest_ok=False, manifest_errors=[msg], errors=[msg])

    manifest: Manifest | None = None
    manifest_errors: list[str] = []
    errors: list[str] = []

    try:
        manifest = load_manifest(root)
    except CorruptionError as exc:
        manifest_errors.append(str(exc))
        errors.append(str(exc))
        return VerifyReport(
            ok=False,
            manifest_ok=False,
            manifest_errors=manifest_errors,
            errors=errors,
        )

    corrupted_segments: list[str] = []
    segments_checked = 0
    max_seg_seq = 0

    for meta in manifest.segments:
        seg_path = root / meta.filename
        if not seg_path.is_file():
            msg = f"MANIFEST references missing segment {meta.filename}"
            manifest_errors.append(msg)
            corrupted_segments.append(meta.filename)
            errors.append(msg)
            continue

        seg_ok, seg_errs, _cnt = validate_segment_file(seg_path, expected_meta=meta)
        segments_checked += 1
        if not seg_ok:
            corrupted_segments.append(meta.filename)
            for err in seg_errs:
                errors.append(err)
                if "manifest " in err:
                    manifest_errors.append(err)
        if meta.entry_count > 0:
            if meta.max_seq >= manifest.next_seq:
                msg = (
                    f"MANIFEST inconsistency: segment {meta.filename} max_seq {meta.max_seq} "
                    f">= manifest.next_seq {manifest.next_seq}"
                )
                manifest_errors.append(msg)
                errors.append(msg)
            if meta.max_seq > max_seg_seq:
                max_seg_seq = meta.max_seq

    corrupted_wal_files: list[str] = []
    wal_frames_checked = 0
    wal_path = root / manifest.active_wal
    if not wal_path.is_file():
        msg = f"MANIFEST references missing active WAL {manifest.active_wal}"
        manifest_errors.append(msg)
        corrupted_wal_files.append(manifest.active_wal)
        errors.append(msg)
    else:
        wal_scan = scan_wal(
            wal_path,
            start_offset=0,
            strict=True,
            min_allowed_seq=max(1, max_seg_seq + 1),
        )
        wal_frames_checked = wal_scan.frames_checked
        if wal_scan.errors:
            corrupted_wal_files.append(manifest.active_wal)
            errors.extend(wal_scan.errors)

    # Check for orphan temp files or unreferenced segment/WAL files
    referenced_segs = {s.filename for s in manifest.segments}
    orphan_files: list[str] = []
    for entry in sorted(root.iterdir()):
        if not entry.is_file():
            continue
        name = entry.name
        if name in (MANIFEST_FILENAME, manifest.active_wal, ".kvwal.lock") or name in referenced_segs:
            continue
        if name.endswith(".tmp") or (name.startswith("seg-") and name.endswith(".sst")) or (
            name.startswith("wal-") and name.endswith(".log")
        ):
            orphan_files.append(name)
            errors.append(f"orphan file present in data directory: {name}")

    manifest_ok = len(manifest_errors) == 0
    ok = (
        manifest_ok
        and len(corrupted_segments) == 0
        and len(corrupted_wal_files) == 0
        and len(orphan_files) == 0
        and len(errors) == 0
    )
    return VerifyReport(
        ok=ok,
        manifest_ok=manifest_ok,
        segments_checked=segments_checked,
        wal_frames_checked=wal_frames_checked,
        corrupted_segments=corrupted_segments,
        corrupted_wal_files=corrupted_wal_files,
        manifest_errors=manifest_errors,
        orphan_files=orphan_files,
        errors=errors,
    )

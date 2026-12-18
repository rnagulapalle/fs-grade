"""Crash-safe segment compaction preserving active snapshot history and lower-level delete markers."""
from __future__ import annotations

from pathlib import Path

from .format import ENTRY_DEL, fsync_dir
from .manifest import Manifest, SegmentMeta, save_manifest_atomic
from .segment import SegmentEntry, read_segment, write_segment_atomic


def compact_entries(
    entry_lists: list[list[SegmentEntry]],
    *,
    has_older_segments: bool,
    min_snapshot_seq: int | None,
) -> list[SegmentEntry]:
    """Merge segment entry lists while preserving snapshot-visible versions and required delete markers."""
    by_key: dict[str, dict[int, SegmentEntry]] = {}
    for entries in entry_lists:
        for e in entries:
            by_key.setdefault(e.key, {})[e.seq] = e

    out: list[SegmentEntry] = []
    for key in sorted(by_key.keys(), key=lambda k: k.encode("utf-8")):
        versions = sorted(by_key[key].values(), key=lambda e: e.seq, reverse=True)
        if not versions:
            continue

        if min_snapshot_seq is None:
            newest = versions[0]
            # Delete-marker retention guard when older segments exist below compaction range
            if newest.kind == ENTRY_DEL and not has_older_segments:
                continue
            out.append(newest)
            continue

        # Active snapshot present: keep all versions strictly newer than min_snapshot_seq
        # (for newer snapshots & OCC validation) plus the single newest version <= min_snapshot_seq.
        newer = [v for v in versions if v.seq > min_snapshot_seq]
        at_or_before = [v for v in versions if v.seq <= min_snapshot_seq]

        out.extend(newer)
        if at_or_before:
            base = at_or_before[0]
            if base.kind == ENTRY_DEL and not has_older_segments:
                pass
            else:
                out.append(base)

    out.sort(key=lambda e: (e.key.encode("utf-8"), -e.seq))
    return out


def select_compaction_slice(
    segments: list[SegmentMeta],
    *,
    segment_ids: list[int] | None = None,
    max_segments: int | None = None,
) -> tuple[int, int] | None:
    """Return inclusive (start_idx, end_idx) slice of manifest.segments to compact, or None."""
    n = len(segments)
    if n == 0:
        return None

    if segment_ids is not None:
        if not segment_ids:
            raise ValueError("segment_ids must not be empty")
        id_to_idx = {s.id: i for i, s in enumerate(segments)}
        indices: list[int] = []
        for sid in segment_ids:
            if sid not in id_to_idx:
                raise ValueError(f"unknown segment id: {sid}")
            indices.append(id_to_idx[sid])
        indices = sorted(set(indices))
        start_idx, end_idx = indices[0], indices[-1]
        if end_idx - start_idx + 1 != len(indices):
            raise ValueError("segment_ids must specify a contiguous slice of active segments")
        return start_idx, end_idx

    if max_segments is not None:
        if max_segments < 1:
            raise ValueError("max_segments must be >= 1")
        if n < 2 and max_segments > 1:
            return None
        take = min(max_segments, n)
        return n - take, n - 1

    # Full compaction of all active segments
    return 0, n - 1


def run_compaction(
    data_dir: Path,
    manifest: Manifest,
    *,
    segment_ids: list[int] | None = None,
    max_segments: int | None = None,
    min_snapshot_seq: int | None = None,
) -> tuple[Manifest, str | None]:
    """Execute crash-safe compaction: write new segment -> atomic MANIFEST swap -> unlink old segments."""
    span = select_compaction_slice(
        manifest.segments,
        segment_ids=segment_ids,
        max_segments=max_segments,
    )
    if span is None:
        return manifest, None

    start_idx, end_idx = span
    targets = manifest.segments[start_idx : end_idx + 1]
    has_older_segments = start_idx > 0

    entry_lists = [read_segment(data_dir / meta.filename, expected_meta=meta) for meta in targets]
    merged = compact_entries(
        entry_lists,
        has_older_segments=has_older_segments,
        min_snapshot_seq=min_snapshot_seq,
    )

    new_seg_id = manifest.next_seg_id
    new_meta: SegmentMeta | None = None
    if merged:
        new_meta = write_segment_atomic(data_dir, new_seg_id, merged)

    new_segments = list(manifest.segments[:start_idx])
    if new_meta is not None:
        new_segments.append(new_meta)
    new_segments.extend(manifest.segments[end_idx + 1 :])

    new_manifest = Manifest(
        version=manifest.version,
        next_seq=manifest.next_seq,
        next_seg_id=new_seg_id + 1,
        active_wal=manifest.active_wal,
        segments=new_segments,
    )
    # Atomic MANIFEST replacement MUST happen BEFORE removing superseded segments.
    save_manifest_atomic(data_dir, new_manifest)

    for old_meta in targets:
        try:
            (data_dir / old_meta.filename).unlink(missing_ok=True)
        except OSError:
            pass
    fsync_dir(data_dir)

    return new_manifest, (new_meta.filename if new_meta is not None else None)

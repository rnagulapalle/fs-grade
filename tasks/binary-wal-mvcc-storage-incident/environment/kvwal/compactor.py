"""Segment compaction for kvwal."""
from __future__ import annotations

from pathlib import Path

from .format import ENTRY_PUT
from .manifest import Manifest, SegmentMeta, save_manifest
from .segment import SegmentEntry, read_segment, write_segment


def select_compaction_slice(
    segments: list[SegmentMeta],
    *,
    segment_ids: list[int] | None = None,
    max_segments: int | None = None,
) -> tuple[int, int] | None:
    n = len(segments)
    if n == 0:
        return None
    if segment_ids is not None:
        if not segment_ids:
            raise ValueError("segment_ids must not be empty")
        id_to_idx = {s.id: i for i, s in enumerate(segments)}
        indices = sorted({id_to_idx[sid] for sid in segment_ids})
        if indices[-1] - indices[0] + 1 != len(indices):
            raise ValueError("segment_ids must specify a contiguous slice of active segments")
        return indices[0], indices[-1]
    if max_segments is not None:
        if max_segments < 1:
            raise ValueError("max_segments must be >= 1")
        if n < 2 and max_segments > 1:
            return None
        take = min(max_segments, n)
        return n - take, n - 1
    return 0, n - 1


def run_compaction(
    data_dir: Path,
    manifest: Manifest,
    *,
    segment_ids: list[int] | None = None,
    max_segments: int | None = None,
) -> tuple[Manifest, str | None]:
    span = select_compaction_slice(
        manifest.segments,
        segment_ids=segment_ids,
        max_segments=max_segments,
    )
    if span is None:
        return manifest, None

    start_idx, end_idx = span
    targets = manifest.segments[start_idx : end_idx + 1]

    latest_by_key: dict[str, SegmentEntry] = {}
    for meta in targets:
        for entry in read_segment(data_dir / meta.filename):
            prev = latest_by_key.get(entry.key)
            if prev is None or entry.seq > prev.seq:
                latest_by_key[entry.key] = entry

    merged = [e for e in latest_by_key.values() if e.kind == ENTRY_PUT]
    new_seg_id = manifest.next_seg_id
    new_meta: SegmentMeta | None = None
    if merged:
        new_meta = write_segment(data_dir, new_seg_id, merged)

    for old_meta in targets:
        old_path = data_dir / old_meta.filename
        if old_path.exists():
            old_path.unlink()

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
    save_manifest(data_dir, new_manifest)
    return new_manifest, (new_meta.filename if new_meta is not None else None)

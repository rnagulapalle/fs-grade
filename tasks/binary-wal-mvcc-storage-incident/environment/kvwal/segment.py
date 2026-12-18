"""Immutable sorted binary SSTable segment writer and reader."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from .format import (
    ENTRY_PUT,
    SST_ENTRY_HEADER_SIZE,
    SST_ENTRY_STRUCT,
    SST_FOOTER_MAGIC,
    SST_FOOTER_STRUCT,
    SST_HEADER_SIZE,
    SST_HEADER_STRUCT,
    SST_MAGIC,
    SST_OFFSET_STRUCT,
    SST_VERSION,
    crc32_bytes,
    segment_filename,
)
from .manifest import SegmentMeta


@dataclass(frozen=True)
class SegmentEntry:
    key: str
    seq: int
    kind: int
    value: bytes


def write_segment(data_dir: Path, seg_id: int, entries: list[SegmentEntry]) -> SegmentMeta:
    filename = segment_filename(seg_id)
    ordered = sorted(entries, key=lambda e: (e.key.encode("utf-8"), -e.seq))
    count = len(ordered)
    parts: list[bytes] = [SST_HEADER_STRUCT.pack(SST_MAGIC, SST_VERSION, count)]
    offsets: list[int] = []
    pos = SST_HEADER_SIZE
    min_seq = 0
    max_seq = 0

    for idx, entry in enumerate(ordered):
        key_bytes = entry.key.encode("utf-8")
        val_bytes = entry.value if entry.kind == ENTRY_PUT else b""
        offsets.append(pos)
        rec = SST_ENTRY_STRUCT.pack(entry.seq, entry.kind, len(key_bytes), len(val_bytes)) + key_bytes + val_bytes
        parts.append(rec)
        pos += len(rec)
        if idx == 0:
            min_seq = entry.seq
            max_seq = entry.seq
        else:
            min_seq = min(min_seq, entry.seq)
            max_seq = max(max_seq, entry.seq)

    index_offset = pos
    index_bytes = b"".join(SST_OFFSET_STRUCT.pack(off) for off in offsets)
    parts.append(index_bytes)
    prefix = b"".join(parts)
    checksum = crc32_bytes(prefix)
    footer = SST_FOOTER_STRUCT.pack(index_offset, len(index_bytes), checksum, SST_FOOTER_MAGIC)

    target = data_dir / filename
    target.write_bytes(prefix + footer)
    return SegmentMeta(
        id=seg_id,
        filename=filename,
        min_seq=min_seq,
        max_seq=max_seq,
        entry_count=count,
    )


def read_segment(path: Path) -> list[SegmentEntry]:
    data = path.read_bytes()
    magic, version, entry_count = SST_HEADER_STRUCT.unpack_from(data, 0)
    if magic != SST_MAGIC or version != SST_VERSION:
        raise ValueError(f"invalid segment header in {path.name}")
    entries: list[SegmentEntry] = []
    pos = SST_HEADER_SIZE
    for _ in range(entry_count):
        seq, kind, klen, vlen = SST_ENTRY_STRUCT.unpack_from(data, pos)
        pos += SST_ENTRY_HEADER_SIZE
        key_bytes = data[pos : pos + klen]
        pos += klen
        val_bytes = data[pos : pos + vlen]
        pos += vlen
        entries.append(SegmentEntry(key=key_bytes.decode("utf-8"), seq=seq, kind=kind, value=val_bytes))
    return entries

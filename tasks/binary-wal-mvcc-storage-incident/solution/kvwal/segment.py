"""Immutable sorted binary SSTable segment writer, reader, and strict validator."""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import threading

from .errors import CorruptionError
from .format import (
    ENTRY_DEL,
    ENTRY_PUT,
    SST_ENTRY_HEADER_SIZE,
    SST_ENTRY_STRUCT,
    SST_FOOTER_MAGIC,
    SST_FOOTER_SIZE,
    SST_FOOTER_STRUCT,
    SST_HEADER_SIZE,
    SST_HEADER_STRUCT,
    SST_MAGIC,
    SST_OFFSET_SIZE,
    SST_OFFSET_STRUCT,
    SST_VERSION,
    VALID_ENTRY_KINDS,
    crc32_bytes,
    fsync_dir,
    segment_filename,
)
from .manifest import SegmentMeta


@dataclass(frozen=True)
class SegmentEntry:
    key: str
    seq: int
    kind: int  # ENTRY_PUT or ENTRY_DEL
    value: bytes


def _sort_entries(entries: list[SegmentEntry]) -> list[SegmentEntry]:
    return sorted(entries, key=lambda e: (e.key.encode("utf-8"), -e.seq))


def encode_segment_bytes(entries: list[SegmentEntry]) -> tuple[bytes, int, int]:
    ordered = _sort_entries(entries)
    count = len(ordered)
    parts: list[bytes] = [SST_HEADER_STRUCT.pack(SST_MAGIC, SST_VERSION, count)]
    offsets: list[int] = []
    pos = SST_HEADER_SIZE

    min_seq = 0
    max_seq = 0
    for idx, entry in enumerate(ordered):
        if entry.kind not in VALID_ENTRY_KINDS:
            raise ValueError(f"invalid entry kind: {entry.kind}")
        if entry.seq < 1:
            raise ValueError(f"invalid entry seq: {entry.seq}")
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
            if entry.seq < min_seq:
                min_seq = entry.seq
            if entry.seq > max_seq:
                max_seq = entry.seq

    index_offset = pos
    index_bytes = b"".join(SST_OFFSET_STRUCT.pack(off) for off in offsets)
    parts.append(index_bytes)
    prefix = b"".join(parts)
    checksum = crc32_bytes(prefix)
    footer = SST_FOOTER_STRUCT.pack(index_offset, len(index_bytes), checksum, SST_FOOTER_MAGIC)
    return prefix + footer, min_seq, max_seq


def write_segment_atomic(data_dir: Path, seg_id: int, entries: list[SegmentEntry]) -> SegmentMeta:
    filename = segment_filename(seg_id)
    raw, min_seq, max_seq = encode_segment_bytes(entries)
    tmp_name = f"{filename}.{os.getpid()}.{threading.get_ident()}.tmp"
    tmp_path = data_dir / tmp_name
    target = data_dir / filename

    fd = os.open(str(tmp_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        view = memoryview(raw)
        written = 0
        while written < len(raw):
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
    return SegmentMeta(
        id=seg_id,
        filename=filename,
        min_seq=min_seq,
        max_seq=max_seq,
        entry_count=len(entries),
    )


def decode_segment_bytes(
    data: bytes,
    *,
    filename: str = "<memory>",
    expected_meta: SegmentMeta | None = None,
) -> tuple[list[SegmentEntry], list[str]]:
    errors: list[str] = []
    total_len = len(data)
    if total_len < SST_HEADER_SIZE + SST_FOOTER_SIZE:
        errors.append(f"{filename}: file too small ({total_len} bytes)")
        return [], errors

    magic, version, entry_count = SST_HEADER_STRUCT.unpack_from(data, 0)
    if magic != SST_MAGIC:
        errors.append(f"{filename}: invalid header magic {magic!r}")
        return [], errors
    if version != SST_VERSION:
        errors.append(f"{filename}: unsupported version {version}")
        return [], errors

    index_offset, index_len, stored_crc, footer_magic = SST_FOOTER_STRUCT.unpack_from(
        data, total_len - SST_FOOTER_SIZE
    )
    if footer_magic != SST_FOOTER_MAGIC:
        errors.append(f"{filename}: invalid footer magic {footer_magic!r}")
        return [], errors

    if index_offset < SST_HEADER_SIZE or index_offset + index_len != total_len - SST_FOOTER_SIZE:
        errors.append(
            f"{filename}: invalid index bounds (offset={index_offset}, len={index_len}, total={total_len})"
        )
        return [], errors
    if index_len != entry_count * SST_OFFSET_SIZE:
        errors.append(
            f"{filename}: index_len {index_len} does not match entry_count {entry_count}"
        )
        return [], errors

    calc_crc = crc32_bytes(memoryview(data)[: index_offset + index_len])
    if calc_crc != stored_crc:
        errors.append(
            f"{filename}: CRC32 mismatch (stored=0x{stored_crc:08x}, calc=0x{calc_crc:08x})"
        )
        return [], errors

    index_offsets = [
        SST_OFFSET_STRUCT.unpack_from(data, index_offset + i * SST_OFFSET_SIZE)[0]
        for i in range(entry_count)
    ]

    entries: list[SegmentEntry] = []
    pos = SST_HEADER_SIZE
    prev_sort_key: tuple[bytes, int] | None = None
    min_seq = 0
    max_seq = 0

    for i in range(entry_count):
        if index_offsets[i] != pos:
            errors.append(
                f"{filename}: index offset mismatch at entry {i} (index={index_offsets[i]}, actual={pos})"
            )
            return [], errors
        if pos + SST_ENTRY_HEADER_SIZE > index_offset:
            errors.append(f"{filename}: truncated entry header at entry {i}")
            return [], errors
        seq, kind, klen, vlen = SST_ENTRY_STRUCT.unpack_from(data, pos)
        pos += SST_ENTRY_HEADER_SIZE
        if pos + klen + vlen > index_offset:
            errors.append(f"{filename}: truncated entry payload at entry {i}")
            return [], errors
        key_bytes = data[pos : pos + klen]
        pos += klen
        val_bytes = data[pos : pos + vlen]
        pos += vlen

        if kind not in VALID_ENTRY_KINDS:
            errors.append(f"{filename}: invalid entry kind {kind} at entry {i}")
            return [], errors
        if seq < 1:
            errors.append(f"{filename}: invalid entry seq {seq} at entry {i}")
            return [], errors
        if klen == 0:
            errors.append(f"{filename}: empty key at entry {i}")
            return [], errors
        try:
            key_str = key_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            errors.append(f"{filename}: invalid UTF-8 key at entry {i}: {exc}")
            return [], errors

        sort_key = (key_bytes, -seq)
        if prev_sort_key is not None and sort_key <= prev_sort_key:
            errors.append(f"{filename}: entries out of canonical (key ASC, seq DESC) order at entry {i}")
            return [], errors
        prev_sort_key = sort_key

        if i == 0:
            min_seq = seq
            max_seq = seq
        else:
            if seq < min_seq:
                min_seq = seq
            if seq > max_seq:
                max_seq = seq

        entries.append(SegmentEntry(key=key_str, seq=seq, kind=kind, value=val_bytes))

    if pos != index_offset:
        errors.append(f"{filename}: trailing unparsed bytes between entries ({pos}) and index ({index_offset})")
        return [], errors

    if expected_meta is not None:
        if expected_meta.entry_count != entry_count:
            errors.append(
                f"{filename}: manifest entry_count {expected_meta.entry_count} != file {entry_count}"
            )
        if entry_count > 0:
            if expected_meta.min_seq != min_seq or expected_meta.max_seq != max_seq:
                errors.append(
                    f"{filename}: manifest seq range [{expected_meta.min_seq}, {expected_meta.max_seq}] "
                    f"!= file [{min_seq}, {max_seq}]"
                )

    return entries, errors


def read_segment(path: Path, expected_meta: SegmentMeta | None = None) -> list[SegmentEntry]:
    if not path.is_file():
        raise CorruptionError(f"missing segment file: {path}")
    entries, errors = decode_segment_bytes(
        path.read_bytes(),
        filename=path.name,
        expected_meta=expected_meta,
    )
    if errors:
        raise CorruptionError("; ".join(errors))
    return entries


def validate_segment_file(
    path: Path,
    expected_meta: SegmentMeta | None = None,
) -> tuple[bool, list[str], int]:
    if not path.is_file():
        return False, [f"missing segment file: {path.name}"], 0
    entries, errors = decode_segment_bytes(
        path.read_bytes(),
        filename=path.name,
        expected_meta=expected_meta,
    )
    return len(errors) == 0, errors, len(entries)

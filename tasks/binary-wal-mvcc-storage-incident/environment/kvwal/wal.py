"""Binary Write-Ahead Log (WAL) framing and replay."""
from __future__ import annotations

from pathlib import Path

from .format import (
    ENTRY_DEL,
    ENTRY_PUT,
    FRAME_BEGIN,
    FRAME_COMMIT,
    FRAME_DEL,
    FRAME_PUT,
    WAL_CRC_SIZE,
    WAL_CRC_STRUCT,
    WAL_HEADER_SIZE,
    WAL_HEADER_STRUCT,
    WAL_MAGIC,
    crc32_bytes,
)
from .segment import SegmentEntry


def encode_frame(
    frame_type: int,
    tx_id: int,
    seq: int,
    key_bytes: bytes = b"",
    val_bytes: bytes = b"",
) -> bytes:
    header = WAL_HEADER_STRUCT.pack(
        WAL_MAGIC,
        frame_type,
        tx_id,
        seq,
        len(key_bytes),
        len(val_bytes),
    )
    body = header + key_bytes + val_bytes
    crc = crc32_bytes(body)
    return body + WAL_CRC_STRUCT.pack(crc)


def append_tx_frames(wal_path: Path, tx_id: int, seq: int, ops: list[tuple[int, str, bytes]]) -> None:
    with wal_path.open("ab") as fh:
        fh.write(encode_frame(FRAME_BEGIN, tx_id, 0))
        for kind, key, value in ops:
            key_bytes = key.encode("utf-8")
            if kind == ENTRY_PUT:
                fh.write(encode_frame(FRAME_PUT, tx_id, seq, key_bytes, value))
            else:
                fh.write(encode_frame(FRAME_DEL, tx_id, seq, key_bytes, b""))
        fh.write(encode_frame(FRAME_COMMIT, tx_id, seq))


def replay_wal(wal_path: Path) -> tuple[list[SegmentEntry], int]:
    """Read frames sequentially from a WAL file and return entries and frame count."""
    if not wal_path.is_file():
        return [], 0
    data = wal_path.read_bytes()
    entries: list[SegmentEntry] = []
    pos = 0
    frames = 0
    while pos < len(data):
        magic, ftype, _tx_id, seq, klen, vlen = WAL_HEADER_STRUCT.unpack_from(data, pos)
        if magic != WAL_MAGIC:
            raise ValueError(f"unexpected WAL magic at offset {pos}: {magic!r}")
        pos += WAL_HEADER_SIZE
        key_bytes = data[pos : pos + klen]
        pos += klen
        val_bytes = data[pos : pos + vlen]
        pos += vlen
        _stored_crc = WAL_CRC_STRUCT.unpack_from(data, pos)[0]
        pos += WAL_CRC_SIZE
        frames += 1

        if ftype == FRAME_PUT:
            entries.append(SegmentEntry(key=key_bytes.decode("utf-8"), seq=seq, kind=ENTRY_PUT, value=val_bytes))
        elif ftype == FRAME_DEL:
            entries.append(SegmentEntry(key=key_bytes.decode("utf-8"), seq=seq, kind=ENTRY_DEL, value=b""))
    return entries, frames

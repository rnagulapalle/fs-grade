"""On-disk binary format definitions and helpers for MANIFEST, WAL, and SSTable segments."""
from __future__ import annotations

import os
from pathlib import Path
import struct
import zlib

MANIFEST_FILENAME = "MANIFEST"
MANIFEST_VERSION = 1

# WAL binary frame format:
#   Header (>4sBQQII, 33 bytes): magic, frame_type, tx_id, seq, key_len, val_len
#   Body: key_bytes (UTF-8), val_bytes (raw bytes)
#   Trailer (>I, 4 bytes): CRC32 over header + key_bytes + val_bytes
WAL_MAGIC = b"KVW1"
WAL_HEADER_STRUCT = struct.Struct(">4sBQQII")
WAL_CRC_STRUCT = struct.Struct(">I")
WAL_HEADER_SIZE = WAL_HEADER_STRUCT.size
WAL_CRC_SIZE = WAL_CRC_STRUCT.size

FRAME_BEGIN = 1
FRAME_PUT = 2
FRAME_DEL = 3
FRAME_COMMIT = 4
FRAME_ABORT = 5
VALID_FRAME_TYPES = frozenset((FRAME_BEGIN, FRAME_PUT, FRAME_DEL, FRAME_COMMIT, FRAME_ABORT))

# Immutable sorted segment (.sst) binary format:
#   File header (>4sII, 12 bytes): magic=b"KVS1", version=1, entry_count=N
#   Body: N entries sorted by (key_bytes ASC, seq DESC)
#     Entry header (>QBII, 17 bytes): seq, kind (1=PUT, 2=DEL), key_len, val_len
#     Followed by key_bytes, val_bytes
#   Index (at index_offset): N big-endian uint64 (>Q) byte offsets to each entry
#   Footer (>QII4s, 20 bytes): index_offset, index_len, crc32, footer_magic=b"KVE1"
#     crc32 = zlib.crc32(file_bytes[:index_offset + index_len]) & 0xFFFFFFFF
SST_MAGIC = b"KVS1"
SST_FOOTER_MAGIC = b"KVE1"
SST_VERSION = 1
SST_HEADER_STRUCT = struct.Struct(">4sII")
SST_ENTRY_STRUCT = struct.Struct(">QBII")
SST_OFFSET_STRUCT = struct.Struct(">Q")
SST_FOOTER_STRUCT = struct.Struct(">QII4s")

SST_HEADER_SIZE = SST_HEADER_STRUCT.size
SST_ENTRY_HEADER_SIZE = SST_ENTRY_STRUCT.size
SST_OFFSET_SIZE = SST_OFFSET_STRUCT.size
SST_FOOTER_SIZE = SST_FOOTER_STRUCT.size

ENTRY_PUT = 1
ENTRY_DEL = 2
VALID_ENTRY_KINDS = frozenset((ENTRY_PUT, ENTRY_DEL))


def crc32_bytes(data: bytes | memoryview) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def segment_filename(seg_id: int) -> str:
    return f"seg-{seg_id:06d}.sst"


def wal_filename(wal_id: int) -> str:
    return f"wal-{wal_id:06d}.log"


def parse_wal_id(filename: str) -> int:
    if filename.startswith("wal-") and filename.endswith(".log"):
        mid = filename[4:-4]
        if mid.isdigit():
            return int(mid)
    return 1


def validate_key(key: str) -> bytes:
    if not isinstance(key, str) or not key:
        raise ValueError("key must be a non-empty str")
    return key.encode("utf-8")


def validate_value(value: bytes) -> bytes:
    if not isinstance(value, (bytes, bytearray)):
        raise ValueError("value must be bytes")
    return bytes(value)


def fsync_dir(path: Path) -> None:
    """Fsync a directory entry so file creation/renames are durable across power loss."""
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(str(path), flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)

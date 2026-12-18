"""On-disk binary format definitions and helpers for MANIFEST, WAL, and SSTable segments."""
from __future__ import annotations

import struct
import zlib

MANIFEST_FILENAME = "MANIFEST"
MANIFEST_VERSION = 1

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

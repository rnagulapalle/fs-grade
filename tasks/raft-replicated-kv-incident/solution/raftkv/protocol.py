"""Wire protocol definitions, binary WAL framing, and canonical hashing helpers."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import struct
from typing import Any
import zlib

from .errors import ProtocolError, StorageCorruptionError

WAL_MAGIC = b"RFW1"
WAL_HEADER_STRUCT = struct.Struct(">4sQQII")
WAL_CRC_STRUCT = struct.Struct(">I")


def crc32_bytes(data: bytes | memoryview) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def canonical_json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")


def canonical_sha256(obj: Any) -> str:
    return hashlib.sha256(canonical_json_bytes(obj)).hexdigest()


@dataclass(frozen=True)
class LogEntry:
    index: int
    term: int
    command: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "index": int(self.index),
            "term": int(self.term),
            "command": dict(self.command),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> LogEntry:
        try:
            idx = int(data["index"])
            term = int(data["term"])
            cmd = data["command"]
            if not isinstance(cmd, dict):
                raise TypeError("command must be a JSON object")
        except (KeyError, TypeError, ValueError) as exc:
            raise ProtocolError(f"invalid log entry: {exc}") from exc
        if idx < 1 or term < 0:
            raise ProtocolError(f"invalid log entry bounds: index={idx} term={term}")
        return cls(index=idx, term=term, command=dict(cmd))


def pack_wal_entry(entry: LogEntry) -> bytes:
    payload = canonical_json_bytes(entry.command)
    hdr = WAL_HEADER_STRUCT.pack(WAL_MAGIC, entry.index, entry.term, 0, len(payload))
    body = hdr + payload
    return body + WAL_CRC_STRUCT.pack(crc32_bytes(body))


def unpack_wal_stream(data: bytes, *, allow_truncated_tail: bool = False) -> list[LogEntry]:
    """Decode framed RFW1 WAL bytes, verifying magic and CRC32 on every frame."""
    entries: list[LogEntry] = []
    pos = 0
    total = len(data)
    hdr_size = WAL_HEADER_STRUCT.size
    crc_size = WAL_CRC_STRUCT.size

    while pos < total:
        if total - pos < hdr_size:
            if allow_truncated_tail:
                break
            raise StorageCorruptionError(f"truncated WAL header at byte offset {pos}")
        magic, index, term, flags, payload_len = WAL_HEADER_STRUCT.unpack_from(data, pos)
        if magic != WAL_MAGIC:
            if allow_truncated_tail and all(b == 0 for b in data[pos:]):
                break
            raise StorageCorruptionError(f"bad WAL magic {magic!r} at byte offset {pos}")
        if flags != 0:
            raise StorageCorruptionError(f"unsupported WAL flags {flags} at byte offset {pos}")
        frame_end = pos + hdr_size + payload_len + crc_size
        if frame_end > total:
            if allow_truncated_tail:
                break
            raise StorageCorruptionError(f"truncated WAL frame at byte offset {pos}")
        body_end = pos + hdr_size + payload_len
        stored_crc = WAL_CRC_STRUCT.unpack_from(data, body_end)[0]
        calc_crc = crc32_bytes(memoryview(data)[pos:body_end])
        if stored_crc != calc_crc:
            if allow_truncated_tail and all(b == 0 for b in data[body_end:frame_end]):
                break
            raise StorageCorruptionError(
                f"WAL CRC mismatch at index={index} offset={pos}: stored={stored_crc:#x} calc={calc_crc:#x}"
            )
        try:
            cmd = json.loads(data[pos + hdr_size : body_end].decode("utf-8"))
        except Exception as exc:
            raise StorageCorruptionError(f"corrupt WAL JSON payload at offset {pos}: {exc}") from exc
        if not isinstance(cmd, dict):
            raise StorageCorruptionError(f"WAL payload at offset {pos} is not a JSON object")
        entries.append(LogEntry(index=index, term=term, command=cmd))
        pos = frame_end
    return entries


def parse_peer_map(peers_spec: str) -> dict[str, str]:
    """Parse 'node-1=http://127.0.0.1:9001,node-2=...' into {node_id: base_url}."""
    out: dict[str, str] = {}
    for item in peers_spec.split(","):
        item = item.strip()
        if not item:
            continue
        if "=" not in item:
            raise ProtocolError(f"peer spec must be id=url, got {item!r}")
        nid, url = item.split("=", 1)
        nid = nid.strip()
        url = url.strip().rstrip("/")
        if not nid or not url:
            raise ProtocolError(f"invalid peer entry {item!r}")
        out[nid] = url
    return out

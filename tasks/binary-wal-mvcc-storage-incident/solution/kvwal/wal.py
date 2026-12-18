"""Binary Write-Ahead Log (WAL) framing, durable append, recovery, and strict validation."""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path

from .errors import CorruptionError
from .format import (
    ENTRY_DEL,
    ENTRY_PUT,
    FRAME_ABORT,
    FRAME_BEGIN,
    FRAME_COMMIT,
    FRAME_DEL,
    FRAME_PUT,
    VALID_FRAME_TYPES,
    WAL_CRC_SIZE,
    WAL_CRC_STRUCT,
    WAL_HEADER_SIZE,
    WAL_HEADER_STRUCT,
    WAL_MAGIC,
    crc32_bytes,
)


@dataclass(frozen=True)
class CommittedTx:
    tx_id: int
    seq: int
    ops: list[tuple[int, str, bytes]]  # (ENTRY_PUT | ENTRY_DEL, key, value)


@dataclass
class WalScanResult:
    committed_txs: list[CommittedTx]
    valid_end_offset: int
    frames_checked: int
    had_torn_tail: bool
    errors: list[str]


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


def encode_tx_frames(tx_id: int, seq: int, ops: list[tuple[int, str, bytes]]) -> bytes:
    parts: list[bytes] = [encode_frame(FRAME_BEGIN, tx_id, 0)]
    for kind, key, value in ops:
        key_bytes = key.encode("utf-8")
        if kind == ENTRY_PUT:
            parts.append(encode_frame(FRAME_PUT, tx_id, seq, key_bytes, value))
        elif kind == ENTRY_DEL:
            parts.append(encode_frame(FRAME_DEL, tx_id, seq, key_bytes, b""))
        else:
            raise ValueError(f"unsupported WAL op kind: {kind}")
    parts.append(encode_frame(FRAME_COMMIT, tx_id, seq))
    return b"".join(parts)


def append_wal_durable(wal_path: Path, payload: bytes) -> int:
    """Append encoded WAL frames durably (write-all + fsync) and return new file size."""
    fd = os.open(str(wal_path), os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        view = memoryview(payload)
        written = 0
        while written < len(payload):
            n = os.write(fd, view[written:])
            written += n
        os.fsync(fd)
        st = os.fstat(fd)
        return int(st.st_size)
    finally:
        os.close(fd)


def truncate_wal_durable(wal_path: Path, offset: int) -> None:
    fd = os.open(str(wal_path), os.O_RDWR)
    try:
        os.ftruncate(fd, offset)
        os.fsync(fd)
    finally:
        os.close(fd)


def _has_later_valid_frame(data: bytes, start_pos: int) -> bool:
    """Detect whether a valid CRC-verified WAL frame exists after a corrupted region."""
    n = len(data)
    search_from = start_pos
    while search_from < n:
        idx = data.find(WAL_MAGIC, search_from)
        if idx < 0:
            return False
        if idx + WAL_HEADER_SIZE + WAL_CRC_SIZE <= n:
            magic, ftype, _tx_id, _seq, klen, vlen = WAL_HEADER_STRUCT.unpack_from(data, idx)
            frame_end = idx + WAL_HEADER_SIZE + klen + vlen + WAL_CRC_SIZE
            if magic == WAL_MAGIC and ftype in VALID_FRAME_TYPES and frame_end <= n:
                stored_crc = WAL_CRC_STRUCT.unpack_from(data, frame_end - WAL_CRC_SIZE)[0]
                calc_crc = crc32_bytes(memoryview(data)[idx : frame_end - WAL_CRC_SIZE])
                if stored_crc == calc_crc:
                    return True
        search_from = idx + 1
    return False


def scan_wal(
    wal_path: Path,
    *,
    start_offset: int = 0,
    strict: bool = False,
    min_allowed_seq: int = 1,
) -> WalScanResult:
    """Parse committed transactions from a WAL file.

    - In recovery mode (`strict=False`): incomplete or corrupted trailing bytes at EOF
      with no subsequent valid frames are treated as a torn tail and ignored (with
      `valid_end_offset` pointing right after the last cleanly committed/aborted tx).
      Mid-WAL corruption followed by later valid frames raises `CorruptionError`.
    - In strict verification mode (`strict=True`): ANY truncated frame, invalid magic,
      bad CRC32, uncommitted trailing transaction, or non-monotonic sequence is recorded
      in `errors`.
    """
    if not wal_path.is_file():
        return WalScanResult([], start_offset, 0, False, [f"WAL file missing: {wal_path.name}"])

    data = wal_path.read_bytes()
    total_len = len(data)
    if start_offset > total_len:
        msg = f"start_offset {start_offset} exceeds WAL size {total_len}"
        if strict:
            return WalScanResult([], total_len, 0, False, [msg])
        raise CorruptionError(msg)

    pos = start_offset
    clean_offset = start_offset
    committed: list[CommittedTx] = []
    in_flight: dict[int, list[tuple[int, str, bytes]]] = {}
    frames_checked = 0
    had_torn_tail = False
    errors: list[str] = []
    last_seq = min_allowed_seq - 1

    while pos < total_len:
        rem = total_len - pos
        if rem < WAL_HEADER_SIZE:
            msg = f"truncated WAL header at offset {pos} ({rem} trailing bytes)"
            if strict:
                errors.append(msg)
            else:
                had_torn_tail = True
            break

        magic, ftype, tx_id, seq, klen, vlen = WAL_HEADER_STRUCT.unpack_from(data, pos)
        frame_len = WAL_HEADER_SIZE + klen + vlen + WAL_CRC_SIZE

        if magic != WAL_MAGIC or ftype not in VALID_FRAME_TYPES or pos + frame_len > total_len:
            msg = f"malformed or truncated WAL frame at offset {pos} (magic={magic!r}, type={ftype})"
            if strict:
                errors.append(msg)
                break
            if _has_later_valid_frame(data, pos + 1):
                raise CorruptionError(f"mid-WAL corruption detected: {msg}")
            had_torn_tail = True
            break

        frame_end = pos + frame_len
        stored_crc = WAL_CRC_STRUCT.unpack_from(data, frame_end - WAL_CRC_SIZE)[0]
        calc_crc = crc32_bytes(memoryview(data)[pos : frame_end - WAL_CRC_SIZE])
        if stored_crc != calc_crc:
            msg = f"WAL CRC32 mismatch at offset {pos} (stored=0x{stored_crc:08x}, calc=0x{calc_crc:08x})"
            if strict:
                errors.append(msg)
                break
            if _has_later_valid_frame(data, frame_end):
                raise CorruptionError(f"mid-WAL CRC32 corruption detected: {msg}")
            had_torn_tail = True
            break

        key_start = pos + WAL_HEADER_SIZE
        key_end = key_start + klen
        val_end = key_end + vlen
        key_bytes = data[key_start:key_end]
        val_bytes = data[key_end:val_end]

        key_str = ""
        if klen > 0:
            try:
                key_str = key_bytes.decode("utf-8")
            except UnicodeDecodeError as exc:
                msg = f"invalid UTF-8 key in WAL frame at offset {pos}: {exc}"
                if strict:
                    errors.append(msg)
                    break
                if _has_later_valid_frame(data, frame_end):
                    raise CorruptionError(f"mid-WAL UTF-8 corruption: {msg}") from exc
                had_torn_tail = True
                break

        frames_checked += 1
        pos = frame_end

        if ftype == FRAME_BEGIN:
            if strict and tx_id in in_flight:
                errors.append(f"duplicate BEGIN for tx_id={tx_id} at offset {pos}")
            in_flight[tx_id] = []
        elif ftype == FRAME_PUT:
            if tx_id not in in_flight:
                if strict:
                    errors.append(f"PUT without BEGIN for tx_id={tx_id} at offset {pos}")
                continue
            if not key_str:
                if strict:
                    errors.append(f"empty key in PUT frame for tx_id={tx_id}")
                continue
            in_flight[tx_id].append((ENTRY_PUT, key_str, val_bytes))
        elif ftype == FRAME_DEL:
            if tx_id not in in_flight:
                if strict:
                    errors.append(f"DEL without BEGIN for tx_id={tx_id} at offset {pos}")
                continue
            if not key_str:
                if strict:
                    errors.append(f"empty key in DEL frame for tx_id={tx_id}")
                continue
            in_flight[tx_id].append((ENTRY_DEL, key_str, b""))
        elif ftype == FRAME_ABORT:
            in_flight.pop(tx_id, None)
            if not in_flight:
                clean_offset = pos
        elif ftype == FRAME_COMMIT:
            if tx_id not in in_flight:
                if strict:
                    errors.append(f"COMMIT without BEGIN for tx_id={tx_id} at offset {pos}")
                continue
            ops = in_flight.pop(tx_id)
            if seq < 1 or (strict and seq <= last_seq):
                errors.append(f"non-monotonic WAL commit seq {seq} <= {last_seq} for tx_id={tx_id}")
            if seq > last_seq:
                last_seq = seq
            committed.append(CommittedTx(tx_id=tx_id, seq=seq, ops=ops))
            if not in_flight:
                clean_offset = pos

    if in_flight:
        if strict:
            errors.append(f"uncommitted WAL transaction(s) at EOF: {sorted(in_flight.keys())}")
        else:
            had_torn_tail = True

    return WalScanResult(
        committed_txs=committed,
        valid_end_offset=clean_offset,
        frames_checked=frames_checked,
        had_torn_tail=had_torn_tail,
        errors=errors,
    )

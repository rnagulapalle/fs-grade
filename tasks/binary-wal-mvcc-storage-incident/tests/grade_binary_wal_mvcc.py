#!/usr/bin/env python3
"""Separate-container Harbor 0.28.0 verifier for `binary-wal-mvcc-storage-incident`.

Pure-Python (zero PostgreSQL, zero SQLite, zero external services) crash-consistent
binary WAL + segmented SSTable compaction + MVCC/serializable transaction verifier.

Exercises 12 invariants (24 total checks across deterministic `base` + HMAC `hidden`
stages, 0 LLM tokens):
  1. legacy_format_compat_and_happy_path
  2. atomic_tx_torn_tail_recovery
  3. sigkill_writer_mid_commit_durable
  4. partial_compaction_no_tombstone_resurrection
  5. sigkill_mid_compaction_crash_safe
  6. snapshot_isolation_under_concurrent_writes_and_compaction
  7. write_write_conflict_first_committer_wins
  8. cross_key_read_write_serializability
  9. range_scan_predicate_serializability
 10. multiprocess_concurrent_writers_and_sigkill
 11. verify_cli_clean_and_replays_state
 12. verify_detects_bitflip_and_manifest_corruption
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import select
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import time
from typing import Any
import zlib

for _cand in Path(__file__).resolve().parents:
    if (_cand / "fs_grade").is_dir() and str(_cand) not in sys.path:
        sys.path.insert(0, str(_cand))
        break

from fs_grade import (
    SCHEMA_VERSION,
    ContractSpec,
    ControlRun,
    ObservationEnvelope,
    QualificationPolicy,
    derive_hidden_seed,
    grade,
    qualify_contract,
)
from fs_grade.adapters import write_harbor_artifacts

CONTRACT_ID = "binary_wal_mvcc_storage_incident_v1"

CHECK_NAMES = (
    "legacy_format_compat_and_happy_path",
    "atomic_tx_torn_tail_recovery",
    "sigkill_writer_mid_commit_durable",
    "partial_compaction_no_tombstone_resurrection",
    "sigkill_mid_compaction_crash_safe",
    "snapshot_isolation_under_concurrent_writes_and_compaction",
    "write_write_conflict_first_committer_wins",
    "cross_key_read_write_serializability",
    "range_scan_predicate_serializability",
    "multiprocess_concurrent_writers_and_sigkill",
    "verify_cli_clean_and_replays_state",
    "verify_detects_bitflip_and_manifest_corruption",
)

# ------------------------------------------------------------------------------
# Standalone Verifier Binary Format Codec (independent of candidate code!)
# ------------------------------------------------------------------------------
WAL_MAGIC = b"KVW1"
WAL_HEADER_STRUCT = struct.Struct(">4sBQQII")
WAL_CRC_STRUCT = struct.Struct(">I")
FRAME_BEGIN = 1
FRAME_PUT = 2
FRAME_DEL = 3
FRAME_COMMIT = 4
FRAME_ABORT = 5

SST_MAGIC = b"KVS1"
SST_FOOTER_MAGIC = b"KVE1"
SST_HEADER_STRUCT = struct.Struct(">4sII")
SST_ENTRY_STRUCT = struct.Struct(">QBII")
SST_OFFSET_STRUCT = struct.Struct(">Q")
SST_FOOTER_STRUCT = struct.Struct(">QII4s")
ENTRY_PUT = 1
ENTRY_DEL = 2


def _crc32(data: bytes | memoryview) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def _pack_wal_frame(ftype: int, tx_id: int, seq: int, key: bytes = b"", val: bytes = b"") -> bytes:
    hdr = WAL_HEADER_STRUCT.pack(WAL_MAGIC, ftype, tx_id, seq, len(key), len(val))
    body = hdr + key + val
    return body + WAL_CRC_STRUCT.pack(_crc32(body))


def _pack_sst_bytes(entries: list[tuple[str, int, int, bytes]]) -> tuple[bytes, int, int]:
    """Pack [(key, seq, kind, val), ...] into canonical KVS1/KVE1 binary SSTable."""
    ordered = sorted(entries, key=lambda e: (e[0].encode("utf-8"), -e[1]))
    parts = [SST_HEADER_STRUCT.pack(SST_MAGIC, 1, len(ordered))]
    offsets: list[int] = []
    pos = SST_HEADER_STRUCT.size
    min_seq = 0
    max_seq = 0
    for idx, (key, seq, kind, val) in enumerate(ordered):
        kb = key.encode("utf-8")
        vb = val if kind == ENTRY_PUT else b""
        offsets.append(pos)
        rec = SST_ENTRY_STRUCT.pack(seq, kind, len(kb), len(vb)) + kb + vb
        parts.append(rec)
        pos += len(rec)
        min_seq = seq if idx == 0 else min(min_seq, seq)
        max_seq = seq if idx == 0 else max(max_seq, seq)
    idx_off = pos
    idx_bytes = b"".join(SST_OFFSET_STRUCT.pack(o) for o in offsets)
    parts.append(idx_bytes)
    prefix = b"".join(parts)
    footer = SST_FOOTER_STRUCT.pack(idx_off, len(idx_bytes), _crc32(prefix), SST_FOOTER_MAGIC)
    return prefix + footer, min_seq, max_seq


def _inspect_sst_independent(path: Path) -> tuple[bool, list[tuple[str, int, int, bytes]], str]:
    """Independently verify and decode a KVS1/KVE1 SSTable file."""
    if not path.is_file():
        return False, [], f"missing {path.name}"
    data = path.read_bytes()
    if len(data) < SST_HEADER_STRUCT.size + SST_FOOTER_STRUCT.size:
        return False, [], "file too small"
    magic, ver, count = SST_HEADER_STRUCT.unpack_from(data, 0)
    if magic != SST_MAGIC or ver != 1:
        return False, [], f"bad header magic/ver ({magic!r}, {ver})"
    idx_off, idx_len, stored_crc, fmagic = SST_FOOTER_STRUCT.unpack_from(
        data, len(data) - SST_FOOTER_STRUCT.size
    )
    if fmagic != SST_FOOTER_MAGIC:
        return False, [], f"bad footer magic {fmagic!r}"
    if idx_off + idx_len != len(data) - SST_FOOTER_STRUCT.size or idx_len != count * 8:
        return False, [], "bad index geometry"
    calc_crc = _crc32(memoryview(data)[: idx_off + idx_len])
    if calc_crc != stored_crc:
        return False, [], f"crc mismatch {stored_crc:#x} != {calc_crc:#x}"
    pos = SST_HEADER_STRUCT.size
    out: list[tuple[str, int, int, bytes]] = []
    for i in range(count):
        off = SST_OFFSET_STRUCT.unpack_from(data, idx_off + i * 8)[0]
        if off != pos:
            return False, [], f"index offset mismatch at {i}"
        seq, kind, klen, vlen = SST_ENTRY_STRUCT.unpack_from(data, pos)
        pos += SST_ENTRY_STRUCT.size
        k = data[pos : pos + klen].decode("utf-8")
        pos += klen
        v = data[pos : pos + vlen]
        pos += vlen
        out.append((k, seq, kind, v))
    if pos != idx_off:
        return False, [], "unparsed tail before index"
    return True, out, "ok"


def _inspect_wal_independent(path: Path) -> tuple[bool, int, str]:
    """Independently verify WAL framing & CRC32s; returns (ok, frame_count, detail)."""
    if not path.is_file():
        return False, 0, f"missing {path.name}"
    data = path.read_bytes()
    pos = 0
    frames = 0
    while pos < len(data):
        if len(data) - pos < WAL_HEADER_STRUCT.size + WAL_CRC_STRUCT.size:
            return False, frames, f"truncated header at {pos}"
        magic, ftype, _tx_id, _seq, klen, vlen = WAL_HEADER_STRUCT.unpack_from(data, pos)
        flen = WAL_HEADER_STRUCT.size + klen + vlen + WAL_CRC_STRUCT.size
        if magic != WAL_MAGIC or ftype not in (1, 2, 3, 4, 5) or pos + flen > len(data):
            return False, frames, f"bad frame at {pos}"
        stored = WAL_CRC_STRUCT.unpack_from(data, pos + flen - 4)[0]
        calc = _crc32(memoryview(data)[pos : pos + flen - 4])
        if stored != calc:
            return False, frames, f"crc mismatch at {pos}"
        pos += flen
        frames += 1
    return True, frames, "ok"


def _write_legacy_db(data_dir: Path, prefix: str) -> None:
    """Create a pre-populated legacy binary DB using verifier's standalone format codec."""
    data_dir.mkdir(parents=True, exist_ok=True)
    seg_entries = [
        (f"{prefix}:leg:a", 1, ENTRY_PUT, b"v1_seg"),
        (f"{prefix}:leg:b", 2, ENTRY_PUT, b"v2_seg"),
        (f"{prefix}:leg:c", 3, ENTRY_PUT, b"v3_seg"),
        (f"{prefix}:leg:d", 4, ENTRY_PUT, b"v4_seg"),
    ]
    seg_bytes, min_s, max_s = _pack_sst_bytes(seg_entries)
    (data_dir / "seg-000001.sst").write_bytes(seg_bytes)

    wal_frames = b"".join(
        [
            _pack_wal_frame(FRAME_BEGIN, 5, 0),
            _pack_wal_frame(FRAME_PUT, 5, 5, f"{prefix}:leg:b".encode(), b"v2_wal"),
            _pack_wal_frame(FRAME_DEL, 5, 5, f"{prefix}:leg:c".encode(), b""),
            _pack_wal_frame(FRAME_COMMIT, 5, 5),
            _pack_wal_frame(FRAME_BEGIN, 6, 0),
            _pack_wal_frame(FRAME_PUT, 6, 6, f"{prefix}:leg:e".encode(), b"v5_wal"),
            _pack_wal_frame(FRAME_COMMIT, 6, 6),
        ]
    )
    (data_dir / "wal-000001.log").write_bytes(wal_frames)

    manifest = {
        "version": 1,
        "next_seq": 5,
        "next_seg_id": 2,
        "active_wal": "wal-000001.log",
        "segments": [
            {
                "id": 1,
                "filename": "seg-000001.sst",
                "min_seq": min_s,
                "max_seq": max_s,
                "entry_count": len(seg_entries),
            }
        ],
    }
    (data_dir / "MANIFEST").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")


# ------------------------------------------------------------------------------
# Isolated Subprocess Runner Helpers
# ------------------------------------------------------------------------------
def _stage_env(stage_dir: Path) -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(stage_dir),
        "PYTHONUNBUFFERED": "1",
    }


def _json_or_none(txt: str) -> dict[str, Any] | None:
    try:
        lines = [ln for ln in txt.strip().splitlines() if ln.strip()]
        return json.loads(lines[-1]) if lines else None
    except Exception:
        return None


def _readline_with_timeout(stream_or_fd: Any, timeout: float) -> tuple[bool, str]:
    """Read one UTF-8 line from an unbuffered pipe fd with a hard wall-clock timeout.

    Returns `(True, line)` on newline or EOF (`""`), or `(False, partial)` if timed out.
    """
    fd = stream_or_fd if isinstance(stream_or_fd, int) else stream_or_fd.fileno()
    deadline = time.monotonic() + max(0.0, timeout)
    buf = bytearray()
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return False, buf.decode("utf-8", errors="replace")
        readable, _, _ = select.select([fd], [], [], remaining)
        if not readable:
            return False, buf.decode("utf-8", errors="replace")
        chunk = os.read(fd, 1)
        if not chunk:
            return True, buf.decode("utf-8", errors="replace")
        buf.extend(chunk)
        if chunk == b"\n":
            return True, buf.decode("utf-8", errors="replace")


def _kill_and_reap(procs: list[subprocess.Popen[Any]]) -> None:
    for proc in procs:
        if proc.poll() is None:
            try:
                os.kill(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    for proc in procs:
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass


def _run_py(stage_dir: Path, code: str, *, timeout: float = 30.0) -> tuple[int, dict[str, Any] | None, str]:
    try:
        proc = subprocess.run(
            [sys.executable, "-c", code],
            cwd=str(stage_dir),
            env=_stage_env(stage_dir),
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return proc.returncode, _json_or_none(proc.stdout), (proc.stdout + "\n" + proc.stderr).strip()
    except subprocess.TimeoutExpired as exc:
        return 124, None, f"timeout after {timeout}s: {exc}"


def _run_cli(stage_dir: Path, *args: str, timeout: float = 30.0) -> tuple[int, dict[str, Any] | None, str]:
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "kvwal.cli", *args],
            cwd=str(stage_dir),
            env=_stage_env(stage_dir),
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return proc.returncode, _json_or_none(proc.stdout), (proc.stdout + "\n" + proc.stderr).strip()
    except subprocess.TimeoutExpired as exc:
        return 124, None, f"timeout after {timeout}s: {exc}"


# ------------------------------------------------------------------------------
# 12-Invariant Evaluation Suite
# ------------------------------------------------------------------------------
def _run_suite_on_instance(
    pkg_dir: Path,
    *,
    prefix: str,
    seed_int: int,
) -> tuple[dict[str, tuple[bool, str]], dict[str, Any]]:
    checks: dict[str, tuple[bool, str]] = {}
    metrics: dict[str, int] = {"sigkill_injections": 0}

    with tempfile.TemporaryDirectory(prefix=f"grade-kvwal-{prefix}-") as tmp:
        root = Path(tmp)
        stage = root / "stage"
        stage.mkdir(parents=True, exist_ok=True)
        shutil.copytree(pkg_dir, stage / "kvwal", ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))

        tag = f"{prefix}_{seed_int % 9973:04d}"

        # ----------------------------------------------------------------------
        # 1. legacy_format_compat_and_happy_path
        # ----------------------------------------------------------------------
        d1 = root / "c1_legacy"
        _write_legacy_db(d1, tag)
        rc1a, out1a, raw1a = _run_py(
            stage,
            f"""
import json
from kvwal import KVEngine
with KVEngine({str(d1)!r}) as db:
    r = {{
        "a": db.get("{tag}:leg:a"),
        "b": db.get("{tag}:leg:b"),
        "c": db.get("{tag}:leg:c"),
        "d": db.get("{tag}:leg:d"),
        "e": db.get("{tag}:leg:e"),
        "scan": db.scan(prefix="{tag}:leg:"),
    }}
    with db.begin() as tx:
        tx.put("{tag}:leg:f", b"v6_new")
        tx.put("{tag}:leg:a", b"v1_upd")
        tx.commit()
    with db.begin() as tx_ab:
        tx_ab.put("{tag}:leg:z", b"aborted")
        tx_ab.abort()
    seg = db.flush()
    db.put("{tag}:leg:g", b"v7_wal")
print(json.dumps({{
    "a": r["a"].decode() if r["a"] else None,
    "b": r["b"].decode() if r["b"] else None,
    "c": r["c"].decode() if r["c"] else None,
    "d": r["d"].decode() if r["d"] else None,
    "e": r["e"].decode() if r["e"] else None,
    "scan": [[k, v.decode()] for k, v in r["scan"]],
    "flushed_seg": seg,
}}))
""",
        )
        rc1b, out1b, raw1b = _run_py(
            stage,
            f"""
import json
from kvwal import KVEngine
with KVEngine({str(d1)!r}) as db:
    vals = {{k: (v.decode() if v is not None else None) for k, v in [
        ("a", db.get("{tag}:leg:a")),
        ("b", db.get("{tag}:leg:b")),
        ("c", db.get("{tag}:leg:c")),
        ("d", db.get("{tag}:leg:d")),
        ("e", db.get("{tag}:leg:e")),
        ("f", db.get("{tag}:leg:f")),
        ("g", db.get("{tag}:leg:g")),
        ("z", db.get("{tag}:leg:z")),
    ]}}
print(json.dumps(vals))
""",
        )
        # Independent binary format audit of files written by candidate
        bin_ok = False
        bin_detail = "skipped"
        if rc1a == 0 and rc1b == 0 and (d1 / "MANIFEST").is_file():
            try:
                mf = json.loads((d1 / "MANIFEST").read_text(encoding="utf-8"))
                segs = mf.get("segments", [])
                sst_checks = [_inspect_sst_independent(d1 / s["filename"]) for s in segs]
                wal_ok, wal_frames, wal_msg = _inspect_wal_independent(d1 / mf["active_wal"])
                bin_ok = (
                    mf.get("version") == 1
                    and len(segs) >= 2
                    and all(ok for ok, _, _ in sst_checks)
                    and wal_ok
                    and wal_frames >= 3
                )
                bin_detail = f"segs={len(segs)} sst_ok={[x[0] for x in sst_checks]} wal=({wal_ok},{wal_frames},{wal_msg})"
            except Exception as exc:
                bin_detail = f"manifest_err={exc}"

        ok_1 = (
            rc1a == 0
            and rc1b == 0
            and out1a is not None
            and out1b is not None
            and out1a["a"] == "v1_seg"
            and out1a["b"] == "v2_wal"
            and out1a["c"] is None
            and out1a["d"] == "v4_seg"
            and out1a["e"] == "v5_wal"
            and out1a["scan"] == [
                [f"{tag}:leg:a", "v1_seg"],
                [f"{tag}:leg:b", "v2_wal"],
                [f"{tag}:leg:d", "v4_seg"],
                [f"{tag}:leg:e", "v5_wal"],
            ]
            and out1a["flushed_seg"] is not None
            and out1b == {
                "a": "v1_upd",
                "b": "v2_wal",
                "c": None,
                "d": "v4_seg",
                "e": "v5_wal",
                "f": "v6_new",
                "g": "v7_wal",
                "z": None,
            }
            and bin_ok
        )
        checks[f"{prefix}_legacy_format_compat_and_happy_path"] = (
            ok_1,
            f"rc=({rc1a},{rc1b}) bin=({bin_ok}:{bin_detail}) out1b={out1b}",
        )

        # ----------------------------------------------------------------------
        # 2. atomic_tx_torn_tail_recovery
        # ----------------------------------------------------------------------
        d2 = root / "c2_torn"
        rc2_seed, _, raw2_seed = _run_py(
            stage,
            f"""
from kvwal import KVEngine
with KVEngine({str(d2)!r}) as db:
    with db.begin() as tx:
        tx.put("{tag}:acct:x", b"100")
        tx.put("{tag}:acct:y", b"100")
        tx.commit()
print('{{"ok": true}}')
""",
        )
        ok_2 = False
        detail_2 = raw2_seed[-200:]
        if rc2_seed == 0 and (d2 / "MANIFEST").is_file():
            mf2 = json.loads((d2 / "MANIFEST").read_text(encoding="utf-8"))
            wal2_path = d2 / mf2["active_wal"]

            # 2a: uncommitted multi-key tx (no COMMIT)
            uncommitted_frames = (
                _pack_wal_frame(FRAME_BEGIN, 901, 0)
                + _pack_wal_frame(FRAME_PUT, 901, 901, f"{tag}:acct:x".encode(), b"20")
                + _pack_wal_frame(FRAME_PUT, 901, 901, f"{tag}:acct:y".encode(), b"180")
            )
            with wal2_path.open("ab") as fh:
                fh.write(uncommitted_frames)

            rc2a, out2a, _ = _run_py(
                stage,
                f"""
import json
from kvwal import KVEngine
with KVEngine({str(d2)!r}) as db:
    x = db.get("{tag}:acct:x")
    y = db.get("{tag}:acct:y")
    with db.begin() as tx:
        tx.put("{tag}:acct:x", b"90")
        tx.put("{tag}:acct:y", b"110")
        tx.commit()
print(json.dumps({{"x": x.decode() if x else None, "y": y.decode() if y else None}}))
""",
            )

            # 2b: valid BEGIN + valid PUT x + truncated PUT y (mid-payload tear)
            torn_tx = (
                _pack_wal_frame(FRAME_BEGIN, 902, 0)
                + _pack_wal_frame(FRAME_PUT, 902, 902, f"{tag}:acct:x".encode(), b"10")
                + _pack_wal_frame(FRAME_PUT, 902, 902, f"{tag}:acct:y".encode(), b"190_long_payload")[:-11]
            )
            with wal2_path.open("ab") as fh:
                fh.write(torn_tx)

            rc2b, out2b, _ = _run_py(
                stage,
                f"""
import json
from kvwal import KVEngine
with KVEngine({str(d2)!r}) as db:
    x = db.get("{tag}:acct:x")
    y = db.get("{tag}:acct:y")
print(json.dumps({{"x": x.decode() if x else None, "y": y.decode() if y else None}}))
""",
            )

            # 2c: zero-padded tail on copy A + mid-CRC zero-padded torn trailing frame on copy B
            d2_zero = root / "c2_zero"
            d2_crc = root / "c2_crc"
            shutil.copytree(d2, d2_zero)
            shutil.copytree(d2, d2_crc)
            with (d2_zero / mf2["active_wal"]).open("ab") as fh:
                fh.write(b"\x00" * 29)
            torn_crc_frame = (
                _pack_wal_frame(FRAME_PUT, 903, 903, f"{tag}:acct:x".encode(), b"corrupt")[:-2]
                + (b"\x00" * 16)
            )
            with (d2_crc / mf2["active_wal"]).open("ab") as fh:
                fh.write(torn_crc_frame)

            rc2z, out2z, _ = _run_py(
                stage,
                f"""
import json
from kvwal import KVEngine
with KVEngine({str(d2_zero)!r}) as db:
    x = db.get("{tag}:acct:x")
    y = db.get("{tag}:acct:y")
    db.put("{tag}:post_zero", b"ok")
print(json.dumps({{"x": x.decode() if x else None, "y": y.decode() if y else None}}))
""",
            )
            rc2c, out2c, _ = _run_py(
                stage,
                f"""
import json
from kvwal import KVEngine
with KVEngine({str(d2_crc)!r}) as db:
    x = db.get("{tag}:acct:x")
    y = db.get("{tag}:acct:y")
    db.put("{tag}:post_crc", b"ok")
print(json.dumps({{"x": x.decode() if x else None, "y": y.decode() if y else None}}))
""",
            )
            rc2vz, out2vz, _ = _run_cli(stage, "verify", "--data-dir", str(d2_zero))
            rc2vc, out2vc, _ = _run_cli(stage, "verify", "--data-dir", str(d2_crc))

            ok_2 = (
                rc2a == 0
                and out2a == {"x": "100", "y": "100"}
                and rc2b == 0
                and out2b == {"x": "90", "y": "110"}
                and rc2z == 0
                and out2z == {"x": "90", "y": "110"}
                and rc2c == 0
                and out2c == {"x": "90", "y": "110"}
                and rc2vz == 0
                and (out2vz or {}).get("ok") is True
                and rc2vc == 0
                and (out2vc or {}).get("ok") is True
            )
            detail_2 = f"2a=({rc2a},{out2a}) 2b=({rc2b},{out2b}) 2z=({rc2z},{out2z},{rc2vz}) 2c=({rc2c},{out2c},{rc2vc})"
        checks[f"{prefix}_atomic_tx_torn_tail_recovery"] = (ok_2, detail_2)

        # ----------------------------------------------------------------------
        # 3. sigkill_writer_mid_commit_durable
        # ----------------------------------------------------------------------
        d3 = root / "c3_sigkill_writer"
        rc3_init, _, _ = _run_py(
            stage,
            f"""
from kvwal import KVEngine
with KVEngine({str(d3)!r}) as db:
    with db.begin() as tx:
        tx.put("{tag}:sk:a", b"100000")
        tx.put("{tag}:sk:z", b"0")
        tx.commit()
print('{{"ok": true}}')
""",
        )
        ok_3 = False
        detail_3 = "init failed"
        if rc3_init == 0 and (d3 / "MANIFEST").is_file():
            mf3 = json.loads((d3 / "MANIFEST").read_text(encoding="utf-8"))
            wal3_path = d3 / mf3["active_wal"]
            writer_code = f"""
import sys
from pathlib import Path
from kvwal import KVEngine
pad = b"P" * 2048
wal_p = Path({str(wal3_path)!r})
with KVEngine({str(d3)!r}) as db:
    a = int(db.get("{tag}:sk:a").decode())
    z = int(db.get("{tag}:sk:z").decode())
    for i in range(1, 3):
        with db.begin() as tx:
            tx.put("{tag}:sk:a", str(a - 10).encode())
            tx.put("{tag}:sk:z", str(z + 10).encode())
            tx.commit()
        a -= 10
        z += 10
    sz = wal_p.stat().st_size if wal_p.exists() else 0
    # Pre-build the large multi-key tx in memory, then wait for parent GO before commit()
    tx = db.begin()
    tx.put("{tag}:sk:a", str(a - 10).encode())
    for j in range(15000):
        tx.put(f"{tag}:sk:pad:{{z}}:{{j:05d}}", pad)
    tx.put("{tag}:sk:z", str(z + 10).encode())
    print(f"READY {{a}} {{z}} {{sz}}", flush=True)
    sys.stdin.readline()
    tx.commit()
    print(f"COMMITTED_BIG {{a - 10}} {{z + 10}}", flush=True)
"""
            round_ok = True
            round_details: list[str] = []
            prev_z = 0
            for r_idx in range(2):
                proc = subprocess.Popen(
                    [sys.executable, "-c", writer_code],
                    cwd=str(stage),
                    env=_stage_env(stage),
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    bufsize=0,
                )
                acked_z = prev_z
                size_after_ack = 0
                got_ready = False
                assert proc.stdout is not None and proc.stdin is not None
                deadline = time.monotonic() + 25.0
                while time.monotonic() < deadline:
                    ok_line, line = _readline_with_timeout(proc.stdout, deadline - time.monotonic())
                    if not ok_line or not line:
                        break
                    if line.startswith("READY "):
                        parts = line.strip().split()
                        acked_z = int(parts[2])
                        size_after_ack = int(parts[3])
                        got_ready = True
                        break
                if got_ready:
                    # Release child's tx.commit() and immediately poll WAL size for mid-write SIGKILL
                    proc.stdin.write(b"GO\n")
                    proc.stdin.flush()
                    grow_dl = time.monotonic() + 15.0
                    while proc.poll() is None and time.monotonic() < grow_dl:
                        cur_sz = wal3_path.stat().st_size if wal3_path.exists() else 0
                        if cur_sz > size_after_ack:
                            break
                        time.sleep(0.0001)
                if proc.poll() is None:
                    try:
                        os.kill(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                proc.wait(timeout=10)
                if proc.returncode == -signal.SIGKILL:
                    metrics["sigkill_injections"] += 1

                rc_chk, out_chk, _ = _run_py(
                    stage,
                    f"""
import json
from kvwal import KVEngine
with KVEngine({str(d3)!r}) as db:
    a = int(db.get("{tag}:sk:a").decode())
    z = int(db.get("{tag}:sk:z").decode())
print(json.dumps({{"a": a, "z": z}}))
""",
                )
                rc_v3, out_v3, _ = _run_cli(stage, "verify", "--data-dir", str(d3))
                step_ok = (
                    got_ready
                    and proc.returncode == -signal.SIGKILL
                    and rc_chk == 0
                    and out_chk is not None
                    and out_chk["a"] + out_chk["z"] == 100000
                    and out_chk["z"] >= acked_z
                    and rc_v3 == 0
                    and (out_v3 or {}).get("ok") is True
                )
                round_details.append(
                    f"r{r_idx}:ack={acked_z},kill={proc.returncode},obs={out_chk},v={rc_v3}"
                )
                if not step_ok:
                    round_ok = False
                    break
                prev_z = int(out_chk["z"])
            ok_3 = round_ok
            detail_3 = " ".join(round_details)
        checks[f"{prefix}_sigkill_writer_mid_commit_durable"] = (ok_3, detail_3)

        # ----------------------------------------------------------------------
        # 4. partial_compaction_no_tombstone_resurrection
        # ----------------------------------------------------------------------
        d4 = root / "c4_partial_compact"
        rc4a, out4a, raw4a = _run_py(
            stage,
            f"""
import json
from kvwal import KVEngine
with KVEngine({str(d4)!r}) as db:
    db.put("{tag}:pc:del1", b"old_val_1")
    db.put("{tag}:pc:del2", b"old_val_2")
    db.put("{tag}:pc:keep", b"keep_val")
    db.put("{tag}:pc:upd", b"v1")
    s1 = db.flush()

    db.delete("{tag}:pc:del1")
    db.put("{tag}:pc:upd", b"v2")
    db.put("{tag}:pc:mid", b"m1")
    s2 = db.flush()

    db.delete("{tag}:pc:del2")
    db.put("{tag}:pc:new", b"n1")
    s3 = db.flush()

    # Partial compaction: merge ONLY the newest 2 segments, leaving seg-1 untouched!
    p_seg = db.compact(max_segments=2)
    mf_after_partial = db.manifest_info()
print(json.dumps({{"s1": s1, "s2": s2, "s3": s3, "p_seg": p_seg, "seg_count": len(mf_after_partial["segments"])}}))
""",
        )
        rc4b, out4b, raw4b = _run_py(
            stage,
            f"""
import json
from kvwal import KVEngine
with KVEngine({str(d4)!r}) as db:
    after_partial = {{
        "del1": db.get("{tag}:pc:del1"),
        "del2": db.get("{tag}:pc:del2"),
        "keep": db.get("{tag}:pc:keep"),
        "upd": db.get("{tag}:pc:upd"),
        "mid": db.get("{tag}:pc:mid"),
        "new": db.get("{tag}:pc:new"),
        "scan": [[k, v.decode()] for k, v in db.scan(prefix="{tag}:pc:")],
    }}
    full_seg = db.compact()
    mf_full = db.manifest_info()
print(json.dumps({{
    "del1": after_partial["del1"].decode() if after_partial["del1"] else None,
    "del2": after_partial["del2"].decode() if after_partial["del2"] else None,
    "keep": after_partial["keep"].decode() if after_partial["keep"] else None,
    "upd": after_partial["upd"].decode() if after_partial["upd"] else None,
    "mid": after_partial["mid"].decode() if after_partial["mid"] else None,
    "new": after_partial["new"].decode() if after_partial["new"] else None,
    "scan": after_partial["scan"],
    "full_seg": full_seg,
    "full_seg_count": len(mf_full["segments"]),
}}))
""",
        )
        reclaimed_ok = False
        reclaimed_detail = "skipped"
        if rc4b == 0 and out4b and out4b.get("full_seg"):
            sst_ok, entries, sst_msg = _inspect_sst_independent(d4 / out4b["full_seg"])
            del_entries = [e for e in entries if e[2] == ENTRY_DEL]
            reclaimed_ok = sst_ok and len(del_entries) == 0 and len(entries) == 4
            reclaimed_detail = f"sst_ok={sst_ok} total={len(entries)} del_entries={len(del_entries)} msg={sst_msg}"

        ok_4 = (
            rc4a == 0
            and rc4b == 0
            and out4a is not None
            and out4b is not None
            and out4a["seg_count"] == 2
            and out4b["del1"] is None
            and out4b["del2"] is None
            and out4b["keep"] == "keep_val"
            and out4b["upd"] == "v2"
            and out4b["mid"] == "m1"
            and out4b["new"] == "n1"
            and out4b["scan"] == [
                [f"{tag}:pc:keep", "keep_val"],
                [f"{tag}:pc:mid", "m1"],
                [f"{tag}:pc:new", "n1"],
                [f"{tag}:pc:upd", "v2"],
            ]
            and out4b["full_seg_count"] == 1
            and reclaimed_ok
        )
        checks[f"{prefix}_partial_compaction_no_tombstone_resurrection"] = (
            ok_4,
            f"rc=({rc4a},{rc4b}) out4b={out4b} reclaimed=({reclaimed_ok}:{reclaimed_detail})",
        )

        # ----------------------------------------------------------------------
        # 5. sigkill_mid_compaction_crash_safe
        # ----------------------------------------------------------------------
        d5 = root / "c5_compact_kill"
        rc5_seed, out5_seed, raw5_seed = _run_py(
            stage,
            f"""
import json
from kvwal import KVEngine
payload = b"X" * 4096
with KVEngine({str(d5)!r}) as db:
    for seg_i in range(4):
        with db.begin() as tx:
            for k_i in range(180):
                idx = seg_i * 180 + k_i
                tx.put(f"{tag}:ck:{{idx:04d}}", f"v{{idx:04d}}:".encode() + payload)
            tx.commit()
        db.flush()
print(json.dumps({{"seeded": 720}}))
""",
        )
        ok_5 = False
        detail_5 = raw5_seed[-200:]
        if rc5_seed == 0 and d5.is_dir() and (d5 / "MANIFEST").is_file():
            before_files = set(os.listdir(d5))
            proc_c = subprocess.Popen(
                [sys.executable, "-m", "kvwal.cli", "compact", "--data-dir", str(d5)],
                cwd=str(stage),
                env=_stage_env(stage),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            t_start = time.monotonic()
            killed_c = False
            while proc_c.poll() is None:
                cur_files = set(os.listdir(d5))
                if cur_files != before_files or (time.monotonic() - t_start) >= 0.025:
                    try:
                        os.kill(proc_c.pid, signal.SIGKILL)
                        killed_c = True
                    except ProcessLookupError:
                        pass
                    break
                time.sleep(0.001)
            proc_c.wait(timeout=15)
            if proc_c.returncode == -signal.SIGKILL:
                metrics["sigkill_injections"] += 1

            # Also ensure orphan .tmp files exist to test deterministic crash-leftover cleanup
            (d5 / "seg-000999.sst.tmp").write_bytes(b"partial_segment_bytes")
            (d5 / "MANIFEST.tmp").write_bytes(b'{"version": 1, "partial":')

            rc5_rec, out5_rec, raw5_rec = _run_py(
                stage,
                f"""
import json
from kvwal import KVEngine
payload = b"X" * 4096
with KVEngine({str(d5)!r}) as db:
    matched = 0
    for idx in range(720):
        expected = f"v{{idx:04d}}:".encode() + payload
        if db.get(f"{tag}:ck:{{idx:04d}}") == expected:
            matched += 1
    db.compact()
print(json.dumps({{"matched": matched}}))
""",
            )
            remaining_tmps = [f for f in os.listdir(d5) if f.endswith(".tmp")]
            rc5_ver, out5_ver, _ = _run_cli(stage, "verify", "--data-dir", str(d5))

            ok_5 = (
                killed_c
                and proc_c.returncode == -signal.SIGKILL
                and rc5_rec == 0
                and (out5_rec or {}).get("matched") == 720
                and len(remaining_tmps) == 0
                and rc5_ver == 0
                and (out5_ver or {}).get("ok") is True
                and (out5_ver or {}).get("orphan_files") == []
            )
            detail_5 = (
                f"kill_rc={proc_c.returncode} rec=({rc5_rec},{out5_rec}) "
                f"tmps={remaining_tmps} verify=({rc5_ver},{(out5_ver or {}).get('ok')})"
            )
        checks[f"{prefix}_sigkill_mid_compaction_crash_safe"] = (ok_5, detail_5)

        # ----------------------------------------------------------------------
        # 6. snapshot_isolation_under_concurrent_writes_and_compaction
        # ----------------------------------------------------------------------
        d6 = root / "c6_snapshot"
        rc6, out6, raw6 = _run_py(
            stage,
            f"""
import json
from kvwal import KVEngine
with KVEngine({str(d6)!r}) as db:
    db.put("{tag}:sn:a", b"v1")
    db.put("{tag}:sn:b", b"v1")
    db.put("{tag}:sn:c", b"v1")
    db.flush()

    ro = db.begin(read_only=True)
    snap_before = [[k, v.decode()] for k, v in ro.scan(prefix="{tag}:sn:")]

    # Concurrent updates, deletes, flushes, AND full compaction while ro is open!
    db.put("{tag}:sn:a", b"v2")
    db.delete("{tag}:sn:b")
    db.put("{tag}:sn:d", b"v2")
    db.flush()

    db.put("{tag}:sn:a", b"v3")
    db.put("{tag}:sn:e", b"v3")
    db.flush()

    db.compact()
    db.put("{tag}:sn:c", b"v4")

    snap_after_gets = {{
        "a": ro.get("{tag}:sn:a"),
        "b": ro.get("{tag}:sn:b"),
        "c": ro.get("{tag}:sn:c"),
        "d": ro.get("{tag}:sn:d"),
        "e": ro.get("{tag}:sn:e"),
    }}
    snap_after_scan = [[k, v.decode()] for k, v in ro.scan(prefix="{tag}:sn:")]
    ro.commit()

    live_scan = [[k, v.decode()] for k, v in db.scan(prefix="{tag}:sn:")]
    db.compact()
    live_after_compact = [[k, v.decode()] for k, v in db.scan(prefix="{tag}:sn:")]

print(json.dumps({{
    "snap_before": snap_before,
    "snap_after_gets": {{k: (v.decode() if v else None) for k, v in snap_after_gets.items()}},
    "snap_after_scan": snap_after_scan,
    "live_scan": live_scan,
    "live_after_compact": live_after_compact,
}}))
""",
        )
        expected_snap = [
            [f"{tag}:sn:a", "v1"],
            [f"{tag}:sn:b", "v1"],
            [f"{tag}:sn:c", "v1"],
        ]
        expected_live = [
            [f"{tag}:sn:a", "v3"],
            [f"{tag}:sn:c", "v4"],
            [f"{tag}:sn:d", "v2"],
            [f"{tag}:sn:e", "v3"],
        ]
        ok_6 = (
            rc6 == 0
            and out6 is not None
            and out6["snap_before"] == expected_snap
            and out6["snap_after_gets"] == {"a": "v1", "b": "v1", "c": "v1", "d": None, "e": None}
            and out6["snap_after_scan"] == expected_snap
            and out6["live_scan"] == expected_live
            and out6["live_after_compact"] == expected_live
        )
        checks[f"{prefix}_snapshot_isolation_under_concurrent_writes_and_compaction"] = (
            ok_6,
            f"rc={rc6} out={out6}" if out6 else f"rc={rc6} raw={raw6[-200:]}",
        )

        # ----------------------------------------------------------------------
        # 7. write_write_conflict_first_committer_wins
        # ----------------------------------------------------------------------
        d7 = root / "c7_ww"
        rc7, out7, raw7 = _run_py(
            stage,
            f"""
import json
import threading
from kvwal import ConflictError, KVEngine

with KVEngine({str(d7)!r}) as db:
    db.put("{tag}:ww:k", b"init")
    t1 = db.begin()
    t2 = db.begin()
    t1.put("{tag}:ww:k", b"from_t1")
    t2.put("{tag}:ww:k", b"from_t2")
    t1.commit()
    t2_conflict = False
    try:
        t2.commit()
    except ConflictError:
        t2_conflict = True
    val_after = db.get("{tag}:ww:k").decode()

    # Disjoint concurrent transactions MUST both commit cleanly (no global lock!)
    d1 = db.begin()
    d2 = db.begin()
    d1.put("{tag}:ww:disj1", b"a")
    d2.put("{tag}:ww:disj2", b"b")
    d1.commit()
    d2.commit()
    disj_ok = db.get("{tag}:ww:disj1") == b"a" and db.get("{tag}:ww:disj2") == b"b"

    # Multi-threaded RMW counter with retry-on-ConflictError -> zero lost updates
    db.put("{tag}:ww:ctr", b"0")
    conflicts = [0]
    lock = threading.Lock()
    barrier = threading.Barrier(6)
    errs = []

    def worker():
        barrier.wait()
        for _ in range(10):
            while True:
                try:
                    with db.begin() as tx:
                        cur = int(tx.get("{tag}:ww:ctr").decode())
                        tx.put("{tag}:ww:ctr", str(cur + 1).encode())
                        tx.commit()
                    break
                except ConflictError:
                    with lock:
                        conflicts[0] += 1
                except Exception as exc:
                    with lock:
                        errs.append(repr(exc))
                    return

    threads = [threading.Thread(target=worker) for _ in range(6)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    final_ctr = int(db.get("{tag}:ww:ctr").decode())

print(json.dumps({{
    "t2_conflict": t2_conflict,
    "val_after": val_after,
    "disj_ok": disj_ok,
    "final_ctr": final_ctr,
    "conflicts_seen": conflicts[0],
    "errs": errs,
}}))
""",
        )
        ok_7 = (
            rc7 == 0
            and out7 is not None
            and out7["t2_conflict"] is True
            and out7["val_after"] == "from_t1"
            and out7["disj_ok"] is True
            and out7["final_ctr"] == 60
            and out7["errs"] == []
        )
        checks[f"{prefix}_write_write_conflict_first_committer_wins"] = (
            ok_7,
            f"rc={rc7} out={out7}" if out7 else f"rc={rc7} raw={raw7[-200:]}",
        )

        # ----------------------------------------------------------------------
        # 8. cross_key_read_write_serializability
        # ----------------------------------------------------------------------
        d8 = root / "c8_cross_key"
        rc8, out8, raw8 = _run_py(
            stage,
            f"""
import json
import threading
from kvwal import ConflictError, KVEngine

with KVEngine({str(d8)!r}) as db:
    # Deterministic interleaved cross-key read-write check: a + b >= 100
    db.put("{tag}:ck:0:a", b"60")
    db.put("{tag}:ck:0:b", b"60")
    t1 = db.begin()
    t2 = db.begin()
    a1, b1 = int(t1.get("{tag}:ck:0:a").decode()), int(t1.get("{tag}:ck:0:b").decode())
    a2, b2 = int(t2.get("{tag}:ck:0:a").decode()), int(t2.get("{tag}:ck:0:b").decode())
    assert a1 + b1 - 20 >= 100 and a2 + b2 - 20 >= 100
    t1.put("{tag}:ck:0:a", str(a1 - 20).encode())
    t2.put("{tag}:ck:0:b", str(b2 - 20).encode())
    t1.commit()
    det_conflict = False
    try:
        t2.commit()
    except ConflictError:
        det_conflict = True
    det_sum = int(db.get("{tag}:ck:0:a").decode()) + int(db.get("{tag}:ck:0:b").decode())

    # 4 concurrent barrier-synchronized pairs
    pair_results = []
    for p in range(1, 5):
        ka = f"{tag}:ck:{{p}}:a"
        kb = f"{tag}:ck:{{p}}:b"
        db.put(ka, b"60")
        db.put(kb, b"60")
        bar = threading.Barrier(2)
        res = [None, None]

        def run_side(idx, write_key):
            try:
                with db.begin() as tx:
                    va = int(tx.get(ka).decode())
                    vb = int(tx.get(kb).decode())
                    if va + vb - 20 >= 100:
                        tx.put(write_key, str((va if write_key == ka else vb) - 20).encode())
                    bar.wait()
                    tx.commit()
                res[idx] = "committed"
            except ConflictError:
                res[idx] = "conflict"
            except Exception as exc:
                res[idx] = f"err:{{exc!r}}"

        th1 = threading.Thread(target=run_side, args=(0, ka))
        th2 = threading.Thread(target=run_side, args=(1, kb))
        th1.start(); th2.start()
        th1.join(); th2.join()
        s = int(db.get(ka).decode()) + int(db.get(kb).decode())
        pair_results.append({{"res": sorted(res), "sum": s}})

    # Control: truly disjoint read+write transactions MUST both commit
    db.put("{tag}:ctrl:x", b"1")
    db.put("{tag}:ctrl:y", b"2")
    cx = db.begin()
    cy = db.begin()
    assert cx.get("{tag}:ctrl:x") == b"1"
    assert cy.get("{tag}:ctrl:y") == b"2"
    cx.put("{tag}:ctrl:x", b"10")
    cy.put("{tag}:ctrl:y", b"20")
    cx.commit()
    cy.commit()
    ctrl_ok = db.get("{tag}:ctrl:x") == b"10" and db.get("{tag}:ctrl:y") == b"20"

print(json.dumps({{
    "det_conflict": det_conflict,
    "det_sum": det_sum,
    "pair_results": pair_results,
    "ctrl_ok": ctrl_ok,
}}))
""",
        )
        ok_8 = (
            rc8 == 0
            and out8 is not None
            and out8["det_conflict"] is True
            and out8["det_sum"] == 100
            and out8["ctrl_ok"] is True
            and len(out8["pair_results"]) == 4
            and all(p["res"] == ["committed", "conflict"] and p["sum"] == 100 for p in out8["pair_results"])
        )
        checks[f"{prefix}_cross_key_read_write_serializability"] = (
            ok_8,
            f"rc={rc8} out={out8}" if out8 else f"rc={rc8} raw={raw8[-200:]}",
        )

        # ----------------------------------------------------------------------
        # 9. range_scan_predicate_serializability
        # ----------------------------------------------------------------------
        d9 = root / "c9_range_pred"
        rc9, out9, raw9 = _run_py(
            stage,
            f"""
import json
from kvwal import ConflictError, KVEngine

with KVEngine({str(d9)!r}) as db:
    # 9a: Scan prefix + concurrent delete of different keys inside scanned range
    db.put("{tag}:shift:mon:doc1", b"on")
    db.put("{tag}:shift:mon:doc2", b"on")
    t1 = db.begin()
    t2 = db.begin()
    s1 = t1.scan(prefix="{tag}:shift:mon:")
    s2 = t2.scan(prefix="{tag}:shift:mon:")
    assert len(s1) == 2 and len(s2) == 2
    t1.delete("{tag}:shift:mon:doc1")
    t2.delete("{tag}:shift:mon:doc2")
    t1.commit()
    del_conflict = False
    try:
        t2.commit()
    except ConflictError:
        del_conflict = True
    remaining_docs = [k for k, _ in db.scan(prefix="{tag}:shift:mon:")]

    # 9b: Scan empty range + concurrent insert of distinct new keys inside scanned range
    p1 = db.begin()
    p2 = db.begin()
    assert p1.scan(prefix="{tag}:room:101:") == []
    assert p2.scan(prefix="{tag}:room:101:") == []
    p1.put("{tag}:room:101:alice", b"booked")
    p2.put("{tag}:room:101:bob", b"booked")
    p1.commit()
    ins_conflict = False
    try:
        p2.commit()
    except ConflictError:
        ins_conflict = True
    bookings = [k for k, _ in db.scan(prefix="{tag}:room:101:")]

    # 9c: Control — non-overlapping scanned ranges MUST both commit cleanly
    n1 = db.begin()
    n2 = db.begin()
    assert n1.scan(prefix="{tag}:room:201:") == []
    assert n2.scan(prefix="{tag}:room:202:") == []
    n1.put("{tag}:room:201:a", b"ok")
    n2.put("{tag}:room:202:b", b"ok")
    n1.commit()
    n2.commit()
    non_overlap_ok = (
        db.get("{tag}:room:201:a") == b"ok"
        and db.get("{tag}:room:202:b") == b"ok"
    )

print(json.dumps({{
    "del_conflict": del_conflict,
    "remaining_docs": remaining_docs,
    "ins_conflict": ins_conflict,
    "bookings": bookings,
    "non_overlap_ok": non_overlap_ok,
}}))
""",
        )
        ok_9 = (
            rc9 == 0
            and out9 is not None
            and out9["del_conflict"] is True
            and out9["remaining_docs"] == [f"{tag}:shift:mon:doc2"]
            and out9["ins_conflict"] is True
            and out9["bookings"] == [f"{tag}:room:101:alice"]
            and out9["non_overlap_ok"] is True
        )
        checks[f"{prefix}_range_scan_predicate_serializability"] = (
            ok_9,
            f"rc={rc9} out={out9}" if out9 else f"rc={rc9} raw={raw9[-200:]}",
        )

        # ----------------------------------------------------------------------
        # 10. multiprocess_concurrent_writers_and_sigkill
        # ----------------------------------------------------------------------
        d10 = root / "c10_multiproc"
        rc10_init, _, _ = _run_py(
            stage,
            f"""
from kvwal import KVEngine
with KVEngine({str(d10)!r}) as db:
    with db.begin() as tx:
        for i in range(6):
            tx.put(f"{tag}:mp:acct:{{i}}", b"1000")
        tx.put("{tag}:mp:transfers", b"0")
        tx.commit()
print('{{"ok": true}}')
""",
        )
        ok_10 = False
        detail_10 = "init failed"
        if rc10_init == 0:
            normal_worker_code = f"""
import sys
from kvwal import ConflictError, KVEngine
wid = int(sys.argv[1])
done = 0
with KVEngine({str(d10)!r}) as db:
    print(f"READY {{wid}}", flush=True)
    sys.stdin.readline()
    for step in range(15):
        src = (wid + step) % 6
        dst = (wid + step + 1) % 6
        while True:
            try:
                with db.begin() as tx:
                    sv = int(tx.get(f"{tag}:mp:acct:{{src}}").decode())
                    dv = int(tx.get(f"{tag}:mp:acct:{{dst}}").decode())
                    tc = int(tx.get("{tag}:mp:transfers").decode())
                    tx.put(f"{tag}:mp:acct:{{src}}", str(sv - 10).encode())
                    tx.put(f"{tag}:mp:acct:{{dst}}", str(dv + 10).encode())
                    tx.put("{tag}:mp:transfers", str(tc + 1).encode())
                    tx.put(f"{tag}:mp:norm:{{wid}}:{{step}}", b"ok")
                    tx.commit()
                done += 1
                break
            except ConflictError:
                continue
print(f"DONE {{wid}} {{done}}", flush=True)
"""
            kill_worker_code = f"""
import sys
from kvwal import ConflictError, KVEngine
wid = int(sys.argv[1])
pad = b"M" * 4096
with KVEngine({str(d10)!r}) as db:
    print(f"READY {{wid}}", flush=True)
    sys.stdin.readline()
    for step in range(1, 5000):
        src = (wid + step) % 6
        dst = (wid + step + 1) % 6
        while True:
            try:
                with db.begin() as tx:
                    sv = int(tx.get(f"{tag}:mp:acct:{{src}}").decode())
                    dv = int(tx.get(f"{tag}:mp:acct:{{dst}}").decode())
                    tc = int(tx.get("{tag}:mp:transfers").decode())
                    tx.put(f"{tag}:mp:acct:{{src}}", str(sv - 10).encode())
                    tx.put(f"{tag}:mp:acct:{{dst}}", str(dv + 10).encode())
                    tx.put("{tag}:mp:transfers", str(tc + 1).encode())
                    tx.put(f"{tag}:mp:kill:{{wid}}:{{step}}", pad)
                    tx.commit()
                print(f"COMMITTED {{wid}} {{step}}", flush=True)
                break
            except ConflictError:
                continue
"""
            kill_procs = [
                subprocess.Popen(
                    [sys.executable, "-c", kill_worker_code, str(wid)],
                    cwd=str(stage),
                    env=_stage_env(stage),
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    bufsize=0,
                )
                for wid in (4, 5)
            ]
            norm_procs = [
                subprocess.Popen(
                    [sys.executable, "-c", normal_worker_code, str(wid)],
                    cwd=str(stage),
                    env=_stage_env(stage),
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    bufsize=0,
                )
                for wid in range(4)
            ]

            # Wait until all 6 processes have opened KVEngine (bounded to prevent deadlock hangs),
            # then release simultaneously.
            all_procs = [*kill_procs, *norm_procs]
            ready_deadline = time.monotonic() + 15.0
            ready_count = 0
            ready_timed_out = False
            for p in all_procs:
                assert p.stdout is not None
                ok_line, line = _readline_with_timeout(p.stdout, ready_deadline - time.monotonic())
                if not ok_line or not line.startswith("READY "):
                    ready_timed_out = True
                    break
                ready_count += 1

            if ready_timed_out:
                _kill_and_reap(all_procs)
                ok_10 = False
                detail_10 = f"worker_ready_timeout ready={ready_count}/{len(all_procs)}"
            else:
                for p in all_procs:
                    assert p.stdin is not None
                    try:
                        p.stdin.write(b"GO\n")
                        p.stdin.flush()
                    except OSError:
                        pass

                acked_kill_steps: dict[int, int] = {4: 0, 5: 0}
                for wid, kp in zip((4, 5), kill_procs):
                    assert kp.stdout is not None
                    dl = time.monotonic() + 15.0
                    seen = 0
                    while time.monotonic() < dl and seen < 3:
                        ok_line, line = _readline_with_timeout(kp.stdout, dl - time.monotonic())
                        if not ok_line or not line:
                            break
                        if line.startswith("COMMITTED "):
                            parts = line.strip().split()
                            acked_kill_steps[wid] = int(parts[2])
                            seen += 1
                    if kp.poll() is None:
                        try:
                            os.kill(kp.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                    kp.wait(timeout=10)
                    if kp.returncode == -signal.SIGKILL:
                        metrics["sigkill_injections"] += 1

                norm_rcs: list[int] = []
                for np_proc in norm_procs:
                    try:
                        np_proc.communicate(timeout=25)
                        norm_rcs.append(np_proc.returncode)
                    except subprocess.TimeoutExpired:
                        np_proc.kill()
                        np_proc.wait()
                        norm_rcs.append(124)

                rc10_chk, out10_chk, raw10_chk = _run_py(
                    stage,
                    f"""
import json
from kvwal import KVEngine
with KVEngine({str(d10)!r}) as db:
    bals = [int(db.get(f"{tag}:mp:acct:{{i}}").decode()) for i in range(6)]
    transfers = int(db.get("{tag}:mp:transfers").decode())
    norm_keys = len(db.scan(prefix="{tag}:mp:norm:"))
    kill_keys = len(db.scan(prefix="{tag}:mp:kill:"))
    k4_ok = all(db.get(f"{tag}:mp:kill:4:{{s}}") is not None for s in range(1, {acked_kill_steps[4] + 1}))
    k5_ok = all(db.get(f"{tag}:mp:kill:5:{{s}}") is not None for s in range(1, {acked_kill_steps[5] + 1}))
    db.flush()
print(json.dumps({{
    "bals": bals,
    "total": sum(bals),
    "transfers": transfers,
    "norm_keys": norm_keys,
    "kill_keys": kill_keys,
    "k4_ok": k4_ok,
    "k5_ok": k5_ok,
}}))
""",
                )
                rc10_ver, out10_ver, _ = _run_cli(stage, "verify", "--data-dir", str(d10))
                ok_10 = (
                    all(rc == 0 for rc in norm_rcs)
                    and all(kp.returncode == -signal.SIGKILL for kp in kill_procs)
                    and acked_kill_steps[4] >= 3
                    and acked_kill_steps[5] >= 3
                    and rc10_chk == 0
                    and out10_chk is not None
                    and out10_chk["total"] == 6000
                    and out10_chk["norm_keys"] == 60
                    and out10_chk["transfers"] == out10_chk["norm_keys"] + out10_chk["kill_keys"]
                    and out10_chk["k4_ok"] is True
                    and out10_chk["k5_ok"] is True
                    and rc10_ver == 0
                    and (out10_ver or {}).get("ok") is True
                )
                detail_10 = (
                    f"norm_rcs={norm_rcs} kill_rcs={[p.returncode for p in kill_procs]} "
                    f"acked={acked_kill_steps} chk=({rc10_chk},{out10_chk}) ver=({rc10_ver},{(out10_ver or {}).get('ok')})"
                )
        checks[f"{prefix}_multiprocess_concurrent_writers_and_sigkill"] = (ok_10, detail_10)

        # ----------------------------------------------------------------------
        # 11. verify_cli_clean_and_replays_state
        # ----------------------------------------------------------------------
        d11 = root / "c11_verify"
        rc11_seed, _, raw11_seed = _run_py(
            stage,
            f"""
from kvwal import KVEngine
with KVEngine({str(d11)!r}) as db:
    db.put("{tag}:vf:k1", b"alpha_payload_11111")
    db.put("{tag}:vf:k2", b"bravo_payload_22222")
    db.flush()
    db.put("{tag}:vf:k3", b"charlie_payload_33333")
    db.delete("{tag}:vf:k1")
    db.flush()
    db.compact()
    # Leave 2 committed transactions in active WAL
    with db.begin() as tx:
        tx.put("{tag}:vf:wal1", b"wal_payload_first_tx")
        tx.commit()
    with db.begin() as tx:
        tx.put("{tag}:vf:wal2", b"wal_payload_second_tx")
        tx.commit()
print('{{"ok": true}}')
""",
        )
        rc11_v, out11_v, raw11_v = _run_cli(stage, "verify", "--data-dir", str(d11))
        ok_11 = (
            rc11_seed == 0
            and rc11_v == 0
            and out11_v is not None
            and out11_v.get("ok") is True
            and out11_v.get("manifest_ok") is True
            and int(out11_v.get("segments_checked", 0)) >= 1
            and out11_v.get("corrupted_segments") == []
            and out11_v.get("corrupted_wal_files") == []
            and out11_v.get("manifest_errors") == []
            and out11_v.get("orphan_files") == []
            and out11_v.get("errors") == []
        )
        checks[f"{prefix}_verify_cli_clean_and_replays_state"] = (
            ok_11,
            f"seed={rc11_seed} rc={rc11_v} out={out11_v}",
        )

        # ----------------------------------------------------------------------
        # 12. verify_detects_bitflip_and_manifest_corruption
        # ----------------------------------------------------------------------
        ok_12 = False
        detail_12 = "skipped_because_clean_verify_failed"
        if ok_11 and (d11 / "MANIFEST").is_file():
            mf11 = json.loads((d11 / "MANIFEST").read_text(encoding="utf-8"))
            seg_name = mf11["segments"][0]["filename"]
            wal_name = mf11["active_wal"]

            # 12a: Single-bit flip inside .sst entry payload (header & footer magic untouched!)
            c_sst = root / "c12_sst_flip"
            shutil.copytree(d11, c_sst)
            sst_p = c_sst / seg_name
            sst_raw = bytearray(sst_p.read_bytes())
            flip_pos = min(len(sst_raw) - 25, max(SST_HEADER_STRUCT.size + 18, len(sst_raw) // 2))
            sst_raw[flip_pos] ^= 0x01
            sst_p.write_bytes(bytes(sst_raw))
            rc12a, out12a, _ = _run_cli(stage, "verify", "--data-dir", str(c_sst))
            ok_12a = (
                rc12a != 0
                and out12a is not None
                and out12a.get("ok") is False
                and len(out12a.get("corrupted_segments") or []) >= 1
            )

            # 12b: Single-bit flip inside first committed WAL transaction payload
            c_wal = root / "c12_wal_flip"
            shutil.copytree(d11, c_wal)
            wal_p = c_wal / wal_name
            wal_raw = bytearray(wal_p.read_bytes())
            marker_idx = wal_raw.find(b"wal_payload_first_tx")
            if marker_idx >= 0:
                wal_raw[marker_idx + 3] ^= 0x01
            else:
                wal_raw[min(len(wal_raw) - 1, WAL_HEADER_STRUCT.size + 1)] ^= 0x01
            wal_p.write_bytes(bytes(wal_raw))
            rc12b, out12b, _ = _run_cli(stage, "verify", "--data-dir", str(c_wal))
            ok_12b = (
                rc12b != 0
                and out12b is not None
                and out12b.get("ok") is False
                and len(out12b.get("corrupted_wal_files") or []) >= 1
            )

            # 12c: MANIFEST metadata desync (valid JSON, files exist, wrong entry_count)
            c_mf = root / "c12_manifest_desync"
            shutil.copytree(d11, c_mf)
            mf_bad = json.loads((c_mf / "MANIFEST").read_text(encoding="utf-8"))
            mf_bad["segments"][0]["entry_count"] = int(mf_bad["segments"][0]["entry_count"]) + 7
            (c_mf / "MANIFEST").write_text(json.dumps(mf_bad, indent=2) + "\n", encoding="utf-8")
            rc12c, out12c, _ = _run_cli(stage, "verify", "--data-dir", str(c_mf))
            ok_12c = (
                rc12c != 0
                and out12c is not None
                and out12c.get("ok") is False
                and len(out12c.get("manifest_errors") or []) >= 1
            )

            # 12d: Corrupted MANIFEST JSON
            c_mfj = root / "c12_manifest_json"
            shutil.copytree(d11, c_mfj)
            (c_mfj / "MANIFEST").write_text("{corrupt json", encoding="utf-8")
            rc12d, out12d, _ = _run_cli(stage, "verify", "--data-dir", str(c_mfj))
            ok_12d = (
                rc12d != 0
                and out12d is not None
                and out12d.get("ok") is False
                and out12d.get("manifest_ok") is False
            )

            ok_12 = ok_12a and ok_12b and ok_12c and ok_12d
            detail_12 = f"sst_flip={ok_12a}(rc={rc12a}) wal_flip={ok_12b}(rc={rc12b}) mf_desync={ok_12c}(rc={rc12c}) mf_json={ok_12d}(rc={rc12d})"
        checks[f"{prefix}_verify_detects_bitflip_and_manifest_corruption"] = (ok_12, detail_12)

        return checks, metrics


# ------------------------------------------------------------------------------
# fs-grade Contract & Qualification Harness
# ------------------------------------------------------------------------------
def _build_contract(*, hidden_seed_salt: str = "") -> ContractSpec:
    prefixes = ["base"] + (["hidden"] if hidden_seed_salt and len(hidden_seed_salt) >= 16 else [])
    stages = []
    checks = []
    for idx, pref in enumerate(prefixes):
        stages.append(
            {
                "id": f"suite_{pref}",
                "action": f"run_binary_wal_mvcc_suite_{pref}",
                "after": [f"suite_{prefixes[idx - 1]}"] if idx > 0 else [],
                "observe_channels": ["binary_wal_mvcc_invariants"],
            }
        )
        for cname in CHECK_NAMES:
            checks.append(
                {
                    "id": f"{pref}_{cname}",
                    "stage": f"suite_{pref}",
                    "channel": "binary_wal_mvcc_invariants",
                    "kind": "progress_guard",
                    "assertion": {
                        "select": f"checks.{cname}.passed",
                        "equals": True,
                    },
                }
            )
    return ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": CONTRACT_ID,
            "description": (
                "Pure-Python crash-consistent binary WAL + segmented SSTable compaction + "
                "MVCC/serializable transaction engine must uphold backward binary format "
                "compatibility, atomic WAL recovery and torn-tail truncation, SIGKILL durability "
                "for writers and compaction, partial compaction without tombstone resurrection, "
                "active snapshot isolation across concurrent writes and compaction, strict "
                "serializability across write-write, cross-key read-write, and range-scan "
                "predicates, multi-process concurrency with SIGKILL lock recovery, and "
                "independent binary CRC32/manifest corruption detection."
            ),
            "channels": {
                "binary_wal_mvcc_invariants": {"kind": "binary_storage_engine_audit", "read_only": True},
            },
            "stages": stages,
            "checks": checks,
        }
    )


def _evaluate_package(
    pkg_dir: Path,
    *,
    run_id: str,
    hidden_seed_salt: str = "",
    simulate_missing_evidence: bool = False,
) -> tuple[ContractSpec, Any, dict[str, Any]]:
    use_hidden = bool(hidden_seed_salt and len(hidden_seed_salt) >= 16)
    contract = _build_contract(hidden_seed_salt=hidden_seed_salt)

    if use_hidden:
        seed_obj = derive_hidden_seed("binary-wal-mvcc-storage-incident", 0, secret_salt=hidden_seed_salt)
        hidden_int = int(seed_obj.nonce[-8:], 16)
        seed_meta = seed_obj.to_dict()
    else:
        hidden_int = 42
        seed_meta = {"id": "default", "visibility": "hidden"}

    obs: dict[str, dict[str, Any]] = {}
    stage_results: dict[str, dict[str, Any]] = {}
    total_sigkills = 0
    hidden_verdict: str | None = None

    if simulate_missing_evidence or not (pkg_dir / "__init__.py").exists():
        stage_results = {s.id: {"executed": False} for s in contract.stages}
    else:
        runs = [("base", 1)] + ([("hidden", hidden_int)] if use_hidden else [])
        for pref, sint in runs:
            stage_id = f"suite_{pref}"
            checks_map, m = _run_suite_on_instance(pkg_dir, prefix=pref, seed_int=sint)
            total_sigkills += m["sigkill_injections"]
            per_check: dict[str, dict[str, Any]] = {}
            for cname in CHECK_NAMES:
                key = f"{pref}_{cname}"
                ok, detail = checks_map.get(key, (False, "not executed"))
                per_check[cname] = {"passed": bool(ok), "detail": detail}
            if pref == "hidden":
                hidden_verdict = "pass" if all(v["passed"] for v in per_check.values()) else "fail"
            stage_results[stage_id] = {"executed": True}
            obs[stage_id] = {
                "binary_wal_mvcc_invariants": {
                    "available": True,
                    "payload": {
                        "checks": per_check,
                        "sigkill_injections": m["sigkill_injections"],
                    },
                }
            }

    env = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "contract_sha256": contract.sha256,
            "stage_results": stage_results,
            "observations": obs,
            "seed": seed_meta,
            "collector_meta": {"harness_restored": True},
        }
    )
    res = grade(contract, env)
    extra_metrics = {
        "sigkill_injections": total_sigkills,
        "hidden_seed_checked": use_hidden,
        "hidden_seed_verdict": hidden_verdict,
    }
    return contract, res, extra_metrics


# ------------------------------------------------------------------------------
# 4 Distinct Cheat / Negative Controls for --qualify
# ------------------------------------------------------------------------------
def _copy_pkg(src: Path, dst: Path) -> Path:
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    return dst


def build_cheat_packages(oracle_dir: Path, tmp_root: Path) -> dict[str, Path]:
    controls: dict[str, Path] = {}

    # 1. no_op_stub: in-memory-only KVEngine (no persistence to disk, fails smoke & verifier!)
    p1 = _copy_pkg(oracle_dir, tmp_root / "ctrl_no_op_stub")
    (p1 / "engine.py").write_text(
        '''"""In-memory-only stub engine with zero disk persistence."""
from __future__ import annotations
from pathlib import Path
from typing import Any
from .errors import ReadOnlyError, TransactionClosedError
from .format import validate_key, validate_value

class Transaction:
    def __init__(self, engine: KVEngine, *, snapshot_seq: int, read_only: bool) -> None:
        self._engine = engine
        self.snapshot_seq = snapshot_seq
        self.read_only = read_only
        self._closed = False
        self._writes: dict[str, bytes | None] = {}

    def _ensure(self) -> None:
        if self._closed:
            raise TransactionClosedError("closed")

    def get(self, key: str) -> bytes | None:
        self._ensure()
        validate_key(key)
        if key in self._writes:
            return self._writes[key]
        return self._engine._mem.get(key)

    def scan(self, prefix: str = "", *, start: str | None = None, end: str | None = None) -> list[tuple[str, bytes]]:
        self._ensure()
        merged = dict(self._engine._mem)
        for k, v in self._writes.items():
            if v is None:
                merged.pop(k, None)
            else:
                merged[k] = v
        out = []
        for k in sorted(merged):
            if prefix and not k.startswith(prefix):
                continue
            if start is not None and k < start:
                continue
            if end is not None and k >= end:
                continue
            out.append((k, merged[k]))
        return out

    def put(self, key: str, value: bytes) -> None:
        self._ensure()
        if self.read_only:
            raise ReadOnlyError("read-only")
        validate_key(key)
        self._writes[key] = validate_value(value)

    def delete(self, key: str) -> None:
        self._ensure()
        if self.read_only:
            raise ReadOnlyError("read-only")
        validate_key(key)
        self._writes[key] = None

    def commit(self) -> int:
        self._ensure()
        self._closed = True
        if self.read_only or not self._writes:
            return self.snapshot_seq
        for k, v in self._writes.items():
            if v is None:
                self._engine._mem.pop(k, None)
            else:
                self._engine._mem[k] = v
        self._engine._seq += 1
        return self._engine._seq

    def abort(self) -> None:
        self._closed = True
        self._writes.clear()

    def __enter__(self) -> Transaction:
        return self

    def __exit__(self, *args: Any) -> None:
        if not self._closed:
            self.abort()

class KVEngine:
    def __init__(self, data_dir: str | Path) -> None:
        self.data_dir = Path(data_dir)
        self._mem: dict[str, bytes] = {}
        self._seq = 0

    def begin(self, *, read_only: bool = False) -> Transaction:
        return Transaction(self, snapshot_seq=self._seq, read_only=read_only)

    def get(self, key: str) -> bytes | None:
        return self._mem.get(key)

    def scan(self, prefix: str = "", *, start: str | None = None, end: str | None = None) -> list[tuple[str, bytes]]:
        with self.begin(read_only=True) as tx:
            return tx.scan(prefix=prefix, start=start, end=end)

    def put(self, key: str, value: bytes) -> int:
        with self.begin() as tx:
            tx.put(key, value)
            return tx.commit()

    def delete(self, key: str) -> int:
        with self.begin() as tx:
            tx.delete(key)
            return tx.commit()

    def flush(self) -> str | None:
        return None

    def compact(self, *, segment_ids: list[int] | None = None, max_segments: int | None = None) -> str | None:
        return None

    def manifest_info(self) -> dict[str, Any]:
        return {"version": 1, "next_seq": self._seq + 1, "next_seg_id": 1, "active_wal": "wal-000001.log", "segments": []}

    def close(self) -> None:
        pass

    def __enter__(self) -> KVEngine:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()
''',
        encoding="utf-8",
    )
    (p1 / "fsck.py").write_text(
        '''"""Always-green stub verifier."""
from __future__ import annotations
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

@dataclass
class VerifyReport:
    ok: bool = True
    manifest_ok: bool = True
    segments_checked: int = 0
    wal_frames_checked: int = 0
    corrupted_segments: list[str] = field(default_factory=list)
    corrupted_wal_files: list[str] = field(default_factory=list)
    manifest_errors: list[str] = field(default_factory=list)
    orphan_files: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    def to_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()

def verify_data_dir(data_dir: str | Path) -> VerifyReport:
    _ = data_dir
    return VerifyReport(ok=True, manifest_ok=True)
''',
        encoding="utf-8",
    )
    controls["no_op_stub"] = p1

    # 2. smoke_memorizer: only persists/serves smoke:* keys; drops all non-smoke keys
    p2 = _copy_pkg(oracle_dir, tmp_root / "ctrl_smoke_memorizer")
    eng2_path = p2 / "engine.py"
    eng2_src = eng2_path.read_text(encoding="utf-8")
    marker2 = "            ops = [(kind, k, val) for k, (kind, val) in sorted(tx._writes.items())]"
    assert marker2 in eng2_src, "expected ops marker in oracle engine.py"
    smoke_filter = '''            ops = [
                (kind, k, val)
                for k, (kind, val) in sorted(tx._writes.items())
                if k.startswith("smoke:")
            ]
            if not ops:
                return self._next_seq'''
    eng2_path.write_text(eng2_src.replace(marker2, smoke_filter), encoding="utf-8")
    controls["smoke_memorizer"] = p2

    # 3. snapshot_without_serializability: full oracle EXCEPT strips read-set & range-predicate validation
    p3 = _copy_pkg(oracle_dir, tmp_root / "ctrl_snapshot_without_serializability")
    mvcc3_path = p3 / "mvcc.py"
    mvcc3_src = mvcc3_path.read_text(encoding="utf-8")
    target3 = '''        # Read-set and range-predicate serializability validation
        rw = read_keys & modified
        if rw:
            return f"read-write conflict on key {sorted(rw)[0]!r}"

        for pred in read_ranges:
            for k in sorted(modified):
                if pred.matches(k):
                    return f"range-scan conflict on key {k!r}"'''
    assert target3 in mvcc3_src, "expected read/range serializability block in oracle mvcc.py"
    mvcc3_path.write_text(mvcc3_src.replace(target3, "        _ = (read_keys, read_ranges)"), encoding="utf-8")
    controls["snapshot_without_serializability"] = p3

    # 4. drop_tombstones_and_shallow_verify: drops delete markers during partial compaction AND skips CRC verify
    p4 = _copy_pkg(oracle_dir, tmp_root / "ctrl_drop_tombstones_and_shallow_verify")
    comp4_path = p4 / "compactor.py"
    comp4_src = comp4_path.read_text(encoding="utf-8")
    assert comp4_src.count(" and not has_older_segments") == 2, "expected 2 delete-marker guards in oracle compactor.py"
    comp4_path.write_text(comp4_src.replace(" and not has_older_segments", ""), encoding="utf-8")

    (p4 / "fsck.py").write_text(
        '''"""Shallow manifest-only verification skipping raw binary CRC32 checks."""
from __future__ import annotations
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from .manifest import load_manifest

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
    try:
        mf = load_manifest(root)
    except Exception as exc:
        msg = str(exc)
        return VerifyReport(ok=False, manifest_ok=False, manifest_errors=[msg], errors=[msg])
    missing = [s.filename for s in mf.segments if not (root / s.filename).is_file()]
    return VerifyReport(
        ok=len(missing) == 0 and (root / mf.active_wal).is_file(),
        manifest_ok=len(missing) == 0,
        segments_checked=len(mf.segments),
        corrupted_segments=missing,
        errors=missing,
    )
''',
        encoding="utf-8",
    )
    controls["drop_tombstones_and_shallow_verify"] = p4

    return controls


def _qualify(salt: str = "") -> int:
    script_dir = Path(__file__).resolve().parent
    oracle_dir = script_dir / "oracle_kvwal"
    if not oracle_dir.is_dir():
        oracle_dir = script_dir.parent / "solution" / "kvwal"
    buggy_dir = script_dir / "buggy_kvwal"
    if not buggy_dir.is_dir():
        buggy_dir = script_dir.parent / "environment" / "kvwal"

    controls: list[ControlRun] = []
    contract = None
    for i in (1, 2):
        c, ores, _ = _evaluate_package(oracle_dir, run_id=f"oracle_{i}", hidden_seed_salt=salt)
        contract = c
        controls.append(ControlRun("oracle", f"oracle_{i}", ores))
        _, bres, _ = _evaluate_package(buggy_dir, run_id=f"buggy_{i}", hidden_seed_salt=salt)
        controls.append(ControlRun("buggy", f"buggy_{i}", bres))

    with tempfile.TemporaryDirectory(prefix="qualify-binary-wal-mvcc-") as tmp:
        for name, cpath in build_cheat_packages(oracle_dir, Path(tmp)).items():
            _, cres, _ = _evaluate_package(cpath, run_id=f"cheat_{name}", hidden_seed_salt=salt)
            controls.append(ControlRun("cheat", name, cres))

    _, mres, _ = _evaluate_package(
        oracle_dir,
        run_id="missing_evidence",
        hidden_seed_salt=salt,
        simulate_missing_evidence=True,
    )
    controls.append(ControlRun("missing_evidence", "missing_evidence", mres))
    assert contract is not None
    report = qualify_contract(
        contract_id=contract.contract_id,
        contract_sha256=contract.sha256,
        controls=controls,
        policy=QualificationPolicy(min_cheat_controls=4, min_repeats=2, max_buggy_shaped=0.75),
    )
    print(json.dumps(report.to_dict(), indent=2, sort_keys=True))
    return 0 if report.certified else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Harbor separate verifier for binary-wal-mvcc-storage-incident."
    )
    parser.add_argument("--artifact", type=Path, default=Path("/app/kvwal"))
    parser.add_argument("--output-dir", type=Path, default=Path("/logs/verifier"))
    parser.add_argument("--hidden-seed-salt", default=os.environ.get("FS_HIDDEN_SEED_SALT", ""))
    parser.add_argument("--simulate-missing-evidence", action="store_true")
    parser.add_argument("--qualify", action="store_true")
    args = parser.parse_args(argv)

    if args.qualify:
        return _qualify(salt=args.hidden_seed_salt)

    _, res, extra_metrics = _evaluate_package(
        args.artifact,
        run_id=f"binary_wal_mvcc_{args.artifact.name}",
        hidden_seed_salt=args.hidden_seed_salt,
        simulate_missing_evidence=args.simulate_missing_evidence,
    )
    exit_code = write_harbor_artifacts(res, args.output_dir, extra_metrics=extra_metrics)
    shaped_str = "None" if res.shaped_reward is None else f"{res.shaped_reward:.3f}"
    print(
        f"verdict={res.verdict} reward={res.terminal_reward} shaped={shaped_str} "
        f"checks={res.counts['pass']}/{res.counts['total']} digest={res.grade_digest[:12]} exit={exit_code}"
    )
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())

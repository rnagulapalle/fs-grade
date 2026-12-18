# Incident Ticket INC-7419: Storage Engine Data Loss, Reappearing Deletes, Stale Snapshots & Concurrency Anomalies

## Service Overview

`/app/kvwal` is a pure-Python (standard library only) transactional key-value storage engine built on a binary write-ahead log (WAL), immutable sorted binary segment files (`.sst`), and a `MANIFEST` metadata file.

The engine must remain strictly backward-compatible with existing data directories already written in this binary format. Do not replace the on-disk format or delegate persistence to an external database engine.

### On-Disk Binary Format (`kvwal/format.py`)

All multi-byte integers are big-endian unsigned (`>` in Python `struct`). Keys are non-empty UTF-8 strings; values are arbitrary `bytes`.

1. **`MANIFEST`** — UTF-8 JSON file with schema:
   ```json
   {
     "version": 1,
     "next_seq": 10,
     "next_seg_id": 3,
     "active_wal": "wal-000003.log",
     "segments": [
       {
         "id": 1,
         "filename": "seg-000001.sst",
         "min_seq": 1,
         "max_seq": 4,
         "entry_count": 12
       }
     ]
   }
   ```
   `segments` is ordered oldest-to-newest by segment `id`.

2. **Write-Ahead Log (`wal-XXXXXX.log`)** — sequence of binary frames:
   - Header (`>4sBQQII`, 33 bytes):
     - `magic`: `b"KVW1"` (4 bytes)
     - `frame_type`: `1=BEGIN`, `2=PUT`, `3=DEL`, `4=COMMIT`, `5=ABORT` (1 byte)
     - `tx_id`: uint64
     - `seq`: uint64 (commit sequence number on `PUT`/`DEL`/`COMMIT`, `0` on `BEGIN`/`ABORT`)
     - `key_len`: uint32
     - `val_len`: uint32
   - Body: `key_bytes` (`key_len` bytes) followed by `val_bytes` (`val_len` bytes)
   - Trailer: `crc32` (`>I`, 4 bytes) — `zlib.crc32(header + key_bytes + val_bytes) & 0xFFFFFFFF`

3. **Immutable Sorted Segments (`seg-XXXXXX.sst`)**:
   - File header (`>4sII`, 12 bytes): `(magic=b"KVS1", version=1, entry_count=N)`
   - Body: `N` entries sorted strictly by `(key_bytes ASC, seq DESC)`. Each entry is:
     - Entry header (`>QBII`, 17 bytes): `(seq, kind [1=PUT, 2=DEL], key_len, val_len)`
     - Followed by `key_bytes` (`key_len` bytes) and `val_bytes` (`val_len` bytes)
   - Index section (starting at `index_offset`): `N` uint64 (`>Q`, 8 bytes each) byte offsets pointing to the start of each entry in the file.
   - Footer (`>QII4s`, 20 bytes): `(index_offset, index_len, crc32, footer_magic=b"KVE1")` where `crc32 = zlib.crc32(file_bytes[:index_offset + index_len]) & 0xFFFFFFFF`.

### Public Python API (`kvwal`)

- Exceptions (`kvwal.errors`): `KVError`, `ConflictError(KVError)`, `CorruptionError(KVError)`, `ReadOnlyError(KVError)`, `TransactionClosedError(KVError)`.
- `KVEngine(data_dir: str | Path)`:
  - Context manager (`with KVEngine(path) as db:`) and `db.close()`.
  - `db.begin(*, read_only: bool = False) -> Transaction`
  - Single-operation helpers:
    - `db.get(key: str) -> bytes | None`
    - `db.put(key: str, value: bytes) -> int` (returns commit `seq`)
    - `db.delete(key: str) -> int` (returns commit `seq`)
    - `db.scan(prefix: str = "", *, start: str | None = None, end: str | None = None) -> list[tuple[str, bytes]]` (returns sorted `(key, value)` pairs for live keys matching `prefix` and optional inclusive `start` / exclusive `end` bounds)
  - Storage lifecycle:
    - `db.flush() -> str | None` — writes committed in-memory/WAL updates to a new immutable `seg-XXXXXX.sst`, durably updates `MANIFEST`, and rotates `active_wal`. Returns the new segment filename or `None` if nothing was unflushed.
    - `db.compact(*, segment_ids: list[int] | None = None, max_segments: int | None = None) -> str | None` — merges active segments into one new sorted immutable segment:
      - If `segment_ids` is given, merges that contiguous subset of active segment IDs.
      - Else if `max_segments` is given, merges the newest `max_segments` active segments.
      - Else merges all active segments.
      - Returns the new segment filename or `None` if fewer than 1 target segment exists (or fewer than 2 when `segment_ids` is omitted).
    - `db.manifest_info() -> dict` — returns current `MANIFEST` metadata.
- `Transaction`:
  - Context manager (`with db.begin() as tx:` automatically aborts on exit if not already committed).
  - Attributes: `tx.snapshot_seq: int`, `tx.read_only: bool`.
  - Methods: `tx.get(key)`, `tx.scan(prefix="", *, start=None, end=None)`, `tx.put(key, value)`, `tx.delete(key)`, `tx.commit() -> int`, `tx.abort() -> None`.
  - Calling `put` or `delete` on a `read_only` transaction raises `ReadOnlyError`.
  - Using a committed or aborted transaction raises `TransactionClosedError` (except `abort()`, which is idempotent).
- `verify_data_dir(data_dir: str | Path) -> VerifyReport` (`kvwal.fsck`):
  - Reads the data directory directly from disk without mutating it.
  - `VerifyReport.to_dict()` returns:
    ```json
    {
      "ok": true,
      "manifest_ok": true,
      "segments_checked": 1,
      "wal_frames_checked": 4,
      "corrupted_segments": [],
      "corrupted_wal_files": [],
      "manifest_errors": [],
      "orphan_files": [],
      "errors": []
    }
    ```

### Public CLI (`python3 -m kvwal.cli`)

- `init --data-dir DIR` -> `{"ok": true, "data_dir": "..."}`
- `put --data-dir DIR --key K --value V` -> `{"ok": true, "key": K, "seq": N}`
- `get --data-dir DIR --key K` -> `{"found": bool, "key": K, "value": str | null}`
- `delete --data-dir DIR --key K` -> `{"ok": true, "key": K, "seq": N}`
- `scan --data-dir DIR [--prefix P] [--start S] [--end E]` -> `{"items": [{"key": K, "value": V}, ...]}`
- `tx --data-dir DIR --ops JSON` -> applies `[{"op":"put","key":...,"value":...}, {"op":"delete","key":...}]` atomically in one transaction; prints `{"ok": true, "seq": N}`
- `flush --data-dir DIR` -> `{"ok": true, "segment": str | null}`
- `compact --data-dir DIR [--segment-ids 2,3] [--max-segments N]` -> `{"ok": true, "segment": str | null}`
- `verify --data-dir DIR` -> prints `VerifyReport` JSON; exits `0` iff `ok` is `true`, non-zero otherwise.

Existing smoke tests live in `tests/test_smoke.py` (`python3 check_visible.py` runs them).

## Production Incident Report (INC-7419)

After a power-loss event, routine background compaction, and a traffic spike with multiple worker processes sharing a storage directory, infrastructure engineering observed seven production failures:

1. **Half-applied transactions and startup crashes after abrupt process termination:**
   - When a writer process was killed (`SIGKILL`) partway through writing a multi-key transaction, reopening the store left some keys updated while sibling keys in the same transaction were never applied.
   - Incomplete or zero-padded bytes at the tail of the active WAL after a crash caused startup to fail with binary decoding errors instead of cleanly discarding the incomplete tail and preserving all previously committed transactions.
   - Committed transactions whose `commit()` call had already returned were occasionally missing after an abrupt process kill.
2. **Deleted keys reappearing after partial compaction:**
   - A key written in an older segment was later deleted and flushed to a newer segment. After a partial compaction merged the newer segments while leaving the older segment untouched, reading that key returned its old value instead of `None`.
   - Conversely, when all segments are compacted together and no active snapshot needs older history, deleted entries should be reclaimed cleanly.
3. **Corrupted manifest, lost keys, and leftover temporary files after a crash during compaction:**
   - Killing a process during compaction left `MANIFEST` unreadable or referencing missing segment files, lost committed keys, and left stale `.tmp` files in the data directory.
4. **Long-running read snapshots seeing mid-flight mutations and disappearing history:**
   - A read-only snapshot transaction (`begin(read_only=True)`) saw newer concurrent writes, deletions, or missing historical values when other writers committed, flushed, and ran compaction while the snapshot was still open.
5. **Concurrent transaction anomalies (lost updates, cross-key invariant violations, and range-scan anomalies):**
   - Concurrent transactions updating the same key silently overwrote each other instead of allowing one to commit and rejecting the conflicting transaction with `ConflictError`.
   - Two concurrent transactions that both read accounts `A` and `B` (checking `A + B >= 100`) and updated disjoint keys (`T1` updated `A`, `T2` updated `B`) both committed, violating the shared invariant.
   - Two concurrent transactions that each called `scan(prefix=...)` to verify a range condition and then modified or deleted different keys (or inserted a new key) inside that scanned range both committed, violating the range invariant.
   - Non-conflicting transactions touching unrelated keys must still commit cleanly.
6. **Multi-process log interleaving, lost commits, and wedged state:**
   - Running multiple OS processes concurrently against the same data directory caused interleaved WAL bytes, sequence-number collisions, lost committed updates, or stuck access after a worker process terminated abruptly (`SIGKILL`).
7. **False-green integrity verification (`verify`):**
   - `python3 -m kvwal.cli verify` reported `ok: true` and exited `0` even when raw bytes inside an `.sst` segment payload or inside a committed WAL frame were flipped, or when `MANIFEST` metadata disagreed with the binary files on disk.

## Task

Investigate `kvwal/` and fix the underlying defects across WAL recovery, segment compaction, manifest durability, snapshot visibility, transaction isolation, multi-process coordination, and binary integrity verification so the engine upholds every durability, isolation, compaction, backward-compatibility, and verification requirement without breaking the public API, CLI, binary format, or existing smoke tests.

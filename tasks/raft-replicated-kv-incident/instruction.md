# Incident Ticket INC-8942: Replicated KV Cluster Stale Reads, Lost Commits, Duplicate Mutations & Convergence Failures

## Service Overview

`/app/raftkv` is a pure-Python (standard library only) 5-node replicated key-value store communicating over TCP/HTTP JSON. Nodes run as independent OS processes (`node-1` through `node-5`), store durable state in their own `--data-dir`, replicate updates across peers, and serve a client HTTP/JSON API.

Do not replace the consensus/storage engine with an external database or third-party package. Preserve the HTTP client API, peer RPC wire protocol, on-disk file layout, and CLI interface described below.

### On-Disk Storage Contract (`--data-dir <dir>`)

Each node stores its durable state in its own data directory:

1. **`meta.json`** — UTF-8 JSON object:
   ```json
   {
     "current_term": 1,
     "voted_for": "node-1",
     "snapshot_index": 0,
     "snapshot_term": 0
   }
   ```
2. **`raft.wal`** — sequence of binary-framed log entries for indices `> snapshot_index`:
   - Header (`>4sQQII`, 28 bytes, big-endian):
     - `magic`: `b"RFW1"` (4 bytes)
     - `index`: `uint64` (1-based strictly monotonic log index)
     - `term`: `uint64`
     - `flags`: `uint32` (`0`)
     - `payload_len`: `uint32` (byte length of UTF-8 JSON command object)
   - Body: `payload_bytes` (`payload_len` bytes, canonical UTF-8 JSON command object)
   - Trailer (`>I`, 4 bytes): `crc32 = zlib.crc32(header + payload_bytes) & 0xFFFFFFFF`
3. **`snapshot.json`** (present whenever `snapshot_index > 0`) — UTF-8 JSON object:
   ```json
   {
     "last_included_index": 25,
     "last_included_term": 2,
     "kv": {
       "key1": {"value": "val1", "version": 1}
     },
     "sessions": {
       "req-123": {"ok": true, "key": "key1", "value": "val1", "version": 1, "index": 3, "term": 1, "deduplicated": false}
     },
     "crc32": 1234567890
   }
   ```
   `crc32` is `zlib.crc32(canonical_bytes) & 0xFFFFFFFF` where `canonical_bytes` is UTF-8 `json.dumps({"kv": ..., "last_included_index": ..., "last_included_term": ..., "sessions": ...}, sort_keys=True, separators=(",", ":"), ensure_ascii=True)`.
4. Atomic replacements should use `<filename>.tmp` in the same directory before replacing the target file.

### Peer RPC Protocol (HTTP POST JSON to `--peers` URLs)

Each node receives its peer map via `--peers node-1=http://host:port,node-2=http://host:port,...` and sends peer RPCs exclusively to those configured URLs:

- `POST /raft/request_vote`
  - Request: `{"term": int, "candidate_id": str, "last_log_index": int, "last_log_term": int}`
  - Response (`200`): `{"term": int, "vote_granted": bool}`
- `POST /raft/append_entries`
  - Request: `{"term": int, "leader_id": str, "prev_index": int, "prev_term": int, "entries": [{"index": int, "term": int, "command": dict}, ...], "leader_commit": int}`
  - Response (`200`): `{"term": int, "success": bool, "match_index": int, "conflict_index": int | null, "conflict_term": int | null}`
- `POST /raft/transfer_snapshot`
  - Request: `{"term": int, "leader_id": str, "last_included_index": int, "last_included_term": int, "kv": dict, "sessions": dict}`
  - Response (`200`): `{"term": int, "success": bool, "last_included_index": int}`

### Client HTTP/JSON API (per node)

- `GET /v1/status` -> `200`:
  `{"node_id", "role", "term", "leader_id", "commit_index", "last_applied", "last_log_index", "last_log_term", "snapshot_index", "snapshot_term", "state_digest", "key_count"}`
- `GET /v1/state` -> `200`:
  `{"node_id", "role", "term", "leader_id", "commit_index", "last_applied", "snapshot_index", "snapshot_term", "state_digest", "kv"}`
  where `state_digest` is the SHA-256 hex digest of canonical JSON (`sort_keys=True, separators=(",", ":")`) of `kv`.
- `GET /v1/kv/{key}`:
  - Must return linearizable reads reflecting all previously acknowledged writes.
  - Non-leaders return `409` (or `307`) with `{"ok": false, "error": "not_leader", "leader_id": ..., "leader_url": ...}`.
  - If the leader cannot confirm it is still part of a live majority, it must reject the request (e.g. `503` or `409`) rather than returning stale local state.
  - On success (`200`): `{"ok": true, "key": K, "found": bool, "value": str | null, "version": int, "index": int, "term": int}`.
- `PUT /v1/kv/{key}` with JSON `{"value": str, "request_id": str?}` (also accepts `X-Request-Id` header):
  - `200`: `{"ok": true, "key": K, "value": str, "version": int, "index": int, "term": int, "deduplicated": bool}`.
- `POST /v1/kv/{key}/incr` with JSON `{"delta": int = 1, "request_id": str?}`:
  - Atomically adds `delta` to the integer stored at `key` (defaulting to `0` if absent), stores `str(new_value)` in KV, and returns `200`: `{"ok": true, "key": K, "value": int, "version": int, "index": int, "term": int, "deduplicated": bool}`.
- `POST /v1/kv/{key}/cas` with JSON `{"expected": str | null, "value": str, "request_id": str?}`:
  - Atomically sets `key` to `value` iff the current value equals `expected` (`None` matches missing key).
  - `200`: `{"ok": true, "key": K, "swapped": bool, "value": str | null, "version": int, "index": int, "term": int, "deduplicated": bool}`.
- `DELETE /v1/kv/{key}` with optional JSON `{"request_id": str?}` / `X-Request-Id`:
  - `200`: `{"ok": true, "key": K, "deleted": bool, "index": int, "term": int, "deduplicated": bool}`.
- `POST /v1/snapshot`:
  - Compacts applied state up to `last_applied` into `snapshot.json` and trims covered entries from `raft.wal`.
  - `200`: `{"ok": true, "snapshot_index": int, "snapshot_term": int}`.

### Public CLI (`python3 -m raftkv.cli`)

- `serve --node-id ID --host HOST --port PORT --peers MAP --data-dir DIR [--election-timeout-ms 200] [--heartbeat-ms 50] [--snapshot-threshold 20]`
- `put --endpoints URLS --key K --value V [--request-id RID]`
- `get --endpoints URLS --key K`
- `incr --endpoints URLS --key K [--delta 1] [--request-id RID]`
- `cas --endpoints URLS --key K [--expected E | --expected-missing] --value V [--request-id RID]`
- `delete --endpoints URLS --key K [--request-id RID]`
- `status --endpoints URLS`
- `snapshot --endpoint URL`
- `audit --endpoints URLS [--data-dirs DIRS]` -> prints JSON `AuditReport` (`ok`, `leader_id`, `term`, `reachable_nodes`, `total_endpoints`, `nodes`, `divergent_nodes`, `corrupted_nodes`, `errors`); exits `0` iff `ok` is `true`, non-zero otherwise.

Existing smoke tests live in `tests/test_smoke.py` (`python3 check_visible.py` runs them).

## Production Incident Report (INC-8942)

During a series of rack switch partitions, host power-offs (`SIGKILL`), client retry storms, and sustained write volume, SRE observed seven production failures on the 5-node cluster:

1. **Stale reads served during network partitions:**
   - When a rack switch isolated the existing leader on the minority side of a 2-vs-3 partition, the majority side elected a new leader and accepted updates. Clients hitting the isolated former leader for `GET /v1/kv/{key}` continued receiving HTTP `200` with old pre-partition values instead of being rejected or redirected.
2. **Acknowledged/exposed values reverted after multi-step failover:**
   - During cascading partitions and leader crashes where an older leader rejoined a quorum with leftover entries from an earlier term, values from that earlier term became visible as committed and were subsequently overwritten when another node with a higher-term entry won a later election.
3. **Lost writes and split-term elections after abrupt host kills:**
   - After abrupt process termination (`SIGKILL`) and restart, nodes woke up having forgotten recent terms, votes, and acknowledged log entries — occasionally granting conflicting votes within the same term or losing writes that had already been acknowledged to clients.
4. **Nodes remained permanently diverged after partition heal:**
   - When an isolated leader accumulated uncommitted writes that were never accepted by the majority, and the majority elected a new leader and committed fewer new entries at the same positions, healing the partition left the former leader with leftover stale entries and a permanently mismatched key-value state compared to the rest of the cluster.
5. **Duplicate counter increments and broken retries after dropped responses and compaction:**
   - When a client sent an `INCR` or `CAS` with a `request_id`, the network dropped the HTTP response after commit, and the leader crashed before the client retried the same `request_id` on the new leader, the mutation was applied a second time (counters double-incremented; `CAS` returned `swapped: false` instead of the original outcome).
   - Even when retries were handled in memory, retrying a `request_id` after log compaction and node restart still re-applied the mutation.
6. **Lagging followers stuck indefinitely after log compaction:**
   - When a node was partitioned or offline while the rest of the cluster processed enough writes to compact older log entries into a snapshot, bringing the lagging node back caused endless failed catch-up attempts instead of cleanly transferring the compacted state (including client request history) and resuming normal replication.
7. **False-green cluster `audit` reports:**
   - `python3 -m raftkv.cli audit` exited `0` with `ok: true` even when one node's applied key-value state diverged from the rest of the cluster, or when bytes inside a node's on-disk `raft.wal` or `snapshot.json` were corrupted.

## Task

Investigate `raftkv/` and fix the underlying defects across leader read consistency, commit safety, crash-safe disk persistence, log conflict resolution, exact-once client request handling, log compaction and lagging-node catch-up, and cluster/storage auditing without breaking the HTTP API, peer RPC wire protocol, on-disk format, CLI, or existing smoke tests.

# Incident Ticket INC-5408: Order Webhook Delivery Regressions, Duplicates & Drift

## Service Overview

`/app/outbox_dispatcher` is a Python order-event dispatch service backed by PostgreSQL (`DATABASE_URL`), Redis (`REDIS_URL`), and a downstream billing webhook sink (`SINK_URL`).

Order status lifecycle:
- Valid statuses: `pending`, `paid`, `canceled`, `refunded`.
- Valid state transitions:
  - New entity: `pending` or `paid` (requires `amount_cents > 0` and `version >= 1`).
  - `pending` -> `paid` or `canceled`.
  - `paid` -> `refunded` or `canceled`.
  - `canceled` and `refunded` are terminal states; no further transitions are valid once an entity reaches either state.
- Each event for an `entity_id` carries an integer `version` (`>= 1`) and a unique `event_id`. Repeating the exact same `event_id` with identical fields is idempotent. Events with a non-increasing `version` (`<=` current stored version) or an invalid transition must be rejected.

Public CLI (`python3 -m outbox_dispatcher.cli`):

- `init-db` — Initialize the PostgreSQL schema idempotently. Prints JSON `{"ok": true}`.
- `record-event --event-id ID --entity-id EID --status STATUS --version N --amount-cents C` — Validate and record an order state transition and enqueue it for downstream delivery. Prints JSON containing `event_id`, `entity_id`, `status`, `version`, `amount_cents`, and `accepted`. Exits non-zero on invalid inputs, stale versions, or disallowed transitions.
- `run-worker --worker-id NAME [--max-events N] [--lease-ttl-ms MS] [--poll-ms MS]` — Claim and deliver pending order events to `SINK_URL`. Prints JSON summary with `worker_id`, `delivered`, `skipped_stale`, and `errors`.
- `recover [--lease-ttl-ms MS]` — Recover committed events that were not queued or whose in-flight worker lease expired so replacement workers can deliver them. Prints JSON summary with `recovered_pending` and `reclaimed_expired`.
- `status --entity-id EID` — Print JSON containing `entity_id`, `status`, `version`, `amount_cents`, `delivered_status`, and `delivered_version`.
- `verify` — Reconcile PostgreSQL state against the downstream sink and print JSON with:
  - `ok` (bool)
  - `undelivered_events` (int)
  - `missing_at_sink` (int)
  - `duplicate_sink_deliveries` (int)
  - `status_mismatches` (int)
  - `errors` (list of strings)
  Exits `0` iff `ok` is `true`, non-zero otherwise.

### Downstream Sink HTTP API (`SINK_URL`)

- `POST /v1/events`
  - JSON body: `{"event_id": str, "entity_id": str, "status": str, "version": int, "amount_cents": int}`
  - Headers:
    - `Content-Type: application/json`
    - `Idempotency-Key: <string>` (optional; repeated requests with the same key return the originally stored `200` response without creating a duplicate delivery or re-applying the write)
    - `X-Writer-Epoch: <positive integer>` (optional; when supplied, the sink tracks the highest accepted integer per `entity_id` and rejects any request carrying a strictly lower integer with HTTP `409 Conflict` and body `{"accepted": false, "error": "stale_epoch", "entity_id": "...", "current_epoch": N}`)
  - Returns `200 OK` with `{"accepted": true, "delivery_id": "...", "event_id": "...", "entity_id": "...", "status": "...", "version": ..., "writer_epoch": ..., "replayed": bool}`.
  - The sink applies accepted events in arrival order and does not enforce order-lifecycle rules on its own.
- `GET /v1/entities` — Returns `200 OK` with `{"entities": [{"entity_id", "status", "version", "amount_cents", "last_writer_epoch"}, ...]}`.
- `GET /v1/deliveries` — Returns `200 OK` with `{"deliveries": [{"delivery_id", "event_id", "entity_id", "status", "version", "amount_cents", "idempotency_key", "writer_epoch"}, ...]}`.

Existing smoke tests live in `tests/test_smoke.py` (`python3 check_visible.py` runs them against local PostgreSQL, Redis, and a local webhook sink).

## Production Incident Report (INC-5408)

During last night's billing cycle — which involved container CPU throttling pauses, a brief Redis network interruption, mid-flight worker OOM kills (`SIGKILL`), dropped HTTP responses from the webhook receiver, and an abrupt PostgreSQL primary restart — our downstream billing audit uncovered five classes of failures:

1. **Paused workers overwriting newer state after another worker took over:**
   - A worker stalled past its lease TTL while another worker took over the same order and delivered a newer transition (`canceled`). When the stalled worker resumed, its delayed `POST /v1/events` was still accepted by the downstream sink instead of being rejected as stale, and its late database update overwrote the order's delivered status back to an older state (`paid`).
2. **Dropped events during Redis blips and phantom deliveries after failed writes:**
   - Order transitions committed to PostgreSQL while Redis was briefly unreachable were never delivered to the downstream sink, even after `recover` and replacement workers ran.
   - Conversely, an invalid `record-event` request that failed validation and was never committed to PostgreSQL still triggered a downstream webhook delivery.
3. **Duplicate sink deliveries and permanently stuck rows after dropped replies or worker kills:**
   - When the downstream sink accepted an HTTP request (`200 OK`) and the TCP connection reset before our worker read the response — or when a worker was killed (`SIGKILL`) right before committing delivery state — retries either created duplicate deliveries at the sink or left rows wedged in `dispatching` indefinitely.
4. **Out-of-order regressions, concurrent worker reordering, and abrupt PostgreSQL restarts:**
   - Late-arriving lower-version events and post-terminal updates regressed orders out of `canceled` or `refunded` back to `paid` or `pending` in both PostgreSQL and the downstream sink.
   - Multiple concurrent workers processing events for the same order delivered older versions after newer versions, leaving the sink in a regressed state.
   - After an abrupt PostgreSQL primary crash and restart, committed events were lost or duplicated on replay.
5. **False-green verification:**
   - `verify` reported `ok: true` even when PostgreSQL marked events as delivered while the downstream sink had missing deliveries, duplicate deliveries, or a mismatched entity status.

## Task

Investigate `outbox_dispatcher/` and fix the underlying defects so the service upholds all delivery, concurrency, ordering, crash-recovery, and cross-system reconciliation requirements without breaking the CLI interface or existing smoke tests.

# Incident Ticket INC-6142: Multi-Service Checkout Stock Leaks, Double Charges & Drift

## Service Overview

`/app/checkout_saga` is a multi-service Python checkout system composed of three independent processes with isolated data stores:

1. **Inventory Service (`checkout_saga.inventory_server`)** — HTTP service backed by its own PostgreSQL database (`INVENTORY_DATABASE_URL`). Manages SKU stock counters (`available`, `reserved`, `committed`) and per-order reservation records.
2. **Payments Service (`checkout_saga.payments_server`)** — HTTP service backed by its own separate PostgreSQL database (`PAYMENTS_DATABASE_URL`). Manages customer wallet balances (`balance_cents`) and per-order payment records.
3. **Checkout Coordinator CLI (`checkout_saga.cli`)** — Coordinates multi-item customer orders using its own local SQLite state file (`COORDINATOR_DB_PATH`). The coordinator communicates with the inventory and payments services exclusively over HTTP (`INVENTORY_URL` and `PAYMENTS_URL`) and has no direct database connection to either PostgreSQL instance.

### Order Lifecycle

- Valid coordinator order statuses: `pending`, `reserved`, `charged`, `confirmed`, `aborting`, `aborted`.
- Terminal statuses: `confirmed` and `aborted`.
- A `checkout` request specifies an `order_id`, `customer_id`, `amount_cents` (`> 0`), and a non-empty list of `items` (`[{"sku": str, "qty": int}, ...]`, each `qty > 0`).
- Successful checkout reserves all requested SKUs on the inventory service, charges `amount_cents` from the customer's wallet on the payments service, commits the inventory reservation, and records the order as `confirmed`.
- If checkout cannot complete (for example, insufficient stock, insufficient wallet funds, or an unrecoverable error before confirmation), the order is compensated across both services (releasing any inventory reservation and refunding/canceling any payment) and recorded as `aborted`.
- Re-submitting an already-processed `order_id` must be idempotent and never reserve stock or charge a wallet more than once.

### HTTP API Contracts

#### Inventory Service (`INVENTORY_URL`)

- `GET /health` -> `200 {"ok": true, "service": "inventory"}`
- `POST /v1/skus` — Body `{"sku": str, "available": int}` (`>= 0`). Upserts SKU available stock. Returns `200 {"sku", "available", "reserved", "committed"}`.
- `GET /v1/skus` -> `200 {"skus": [{"sku", "available", "reserved", "committed"}, ...]}`
- `GET /v1/skus/{sku}` -> `200 {"sku", "available", "reserved", "committed"}` or `404`.
- `POST /v1/reservations/reserve` — Body `{"order_id": str, "items": [{"sku": str, "qty": int}, ...]}`.
  - Atomically reserves all items (`available -= qty`, `reserved += qty`) and records status `reserved`.
  - Returns `200 {"ok": true, "order_id": str, "status": "reserved", "items": [...]}` on success or idempotent replay.
  - Returns `409 Conflict` if stock is insufficient for any SKU, if any SKU does not exist, or if `order_id` has already been canceled/released.
- `POST /v1/reservations/commit` — Body `{"order_id": str}`.
  - Moves the order's reserved stock to `committed` (`reserved -= qty`, `committed += qty`, status `committed`).
  - Returns `200 {"ok": true, "order_id": str, "status": "committed"}` on success or idempotent replay.
  - Returns `409 Conflict` if the reservation does not exist or is already `released`.
- `POST /v1/reservations/release` — Body `{"order_id": str}`.
  - Releases a `reserved` order back to `available` (`reserved -= qty`, `available += qty`, status `released`).
  - Returns `200 {"ok": true, "order_id": str, "status": "released"}` idempotently even if called repeatedly or for an `order_id` not yet reserved.
  - Returns `409 Conflict` if the reservation is already `committed`.
- `GET /v1/reservations` -> `200 {"reservations": [{"order_id", "status", "items": [{"sku", "qty"}, ...]}, ...]}`
- `GET /v1/reservations/{order_id}` -> `200` or `404`.

#### Payments Service (`PAYMENTS_URL`)

- `GET /health` -> `200 {"ok": true, "service": "payments"}`
- `POST /v1/wallets` — Body `{"customer_id": str, "balance_cents": int}` (`>= 0`). Upserts customer balance. Returns `200 {"customer_id", "balance_cents"}`.
- `GET /v1/wallets` -> `200 {"wallets": [{"customer_id", "balance_cents"}, ...]}`
- `GET /v1/wallets/{customer_id}` -> `200 {"customer_id", "balance_cents"}` or `404`.
- `POST /v1/payments/charge` — Body `{"order_id": str, "customer_id": str, "amount_cents": int}` (`> 0`).
  - Atomically deducts `amount_cents` from the customer's wallet and records status `charged`.
  - Returns `200 {"ok": true, "order_id", "customer_id", "amount_cents", "status": "charged", "replayed": bool}` on success or idempotent replay.
  - Returns `409 Conflict` if the wallet does not exist, has insufficient balance, or if `order_id` has already been refunded/canceled.
- `POST /v1/payments/refund` — Body `{"order_id": str}`.
  - Credits `amount_cents` back to the customer's wallet if currently `charged` and sets status `refunded`.
  - Returns `200 {"ok": true, "order_id": str, "status": "refunded", "refunded_cents": int}` idempotently even if called repeatedly or for an `order_id` not yet charged.
- `GET /v1/payments` -> `200 {"payments": [{"order_id", "customer_id", "amount_cents", "status"}, ...]}`
- `GET /v1/payments/{order_id}` -> `200` or `404`.

### Public CLI (`python3 -m checkout_saga.cli`)

- `init-coordinator` — Initialize `COORDINATOR_DB_PATH` idempotently. Prints JSON `{"ok": true}`.
- `checkout --order-id OID --customer-id CID --amount-cents C --items JSON [--timeout-sec FLOAT]` — Execute checkout for one order. Prints JSON containing `order_id`, `customer_id`, `amount_cents`, `status`, and `reason`. Exits `0` when the order cleanly reaches a terminal state (`confirmed` or `aborted`); exits non-zero on invalid inputs or unrecovered errors.
- `status --order-id OID` — Print JSON containing `order_id`, `customer_id`, `amount_cents`, `items`, `status`, and `reason`. Exits non-zero if not found.
- `recover [--timeout-sec FLOAT]` — Reconcile and drive any non-terminal orders to a consistent terminal state across both downstream services. Prints JSON `{"recovered": int, "confirmed": int, "aborted": int, "errors": int}`. Exits `0` iff `errors == 0`.
- `verify [--timeout-sec FLOAT]` — Reconcile coordinator state against both the inventory service and the payments service. Prints JSON:
  ```json
  {
    "ok": true,
    "in_progress_orders": 0,
    "inventory_mismatches": 0,
    "payment_mismatches": 0,
    "errors": []
  }
  ```
  Exits `0` iff `ok` is `true`, non-zero otherwise.

Existing smoke tests live in `tests/test_smoke.py` (`python3 check_visible.py` runs them against local PostgreSQL instances and local service processes).

## Production Incident Report (INC-6142)

During yesterday's flash sale — which coincided with gateway TCP connection resets, asymmetric network delays to downstream services, coordinator OOM kills (`SIGKILL`), concurrent recovery runs, heavy multi-item bundle contention, and abrupt restarts of both PostgreSQL clusters — operations and finance uncovered six classes of production defects:

1. **Duplicate reservations, double charges, and abandoned charges after dropped HTTP responses:**
   - When the inventory service or payments service committed a request and the TCP connection dropped before the HTTP `200` response reached the coordinator, retrying or recovering the order reserved inventory twice, charged the customer wallet twice, or aborted the order without refunding the committed charge.
2. **Leaked inventory and ghost wallet charges on timed-out aborted orders:**
   - When a slow network link held an in-flight `reserve` or `charge` request past the coordinator's HTTP timeout, the coordinator aborted the order and issued a `release` / `refund` call first. When the delayed original `reserve` or `charge` request finally reached the downstream service moments later, it still executed — locking inventory in `reserved` or deducting wallet funds for an already-`aborted` order.
3. **Stuck orders and duplicate compensations after abrupt coordinator kills and concurrent recovery:**
   - When the coordinator process was killed (`SIGKILL`) right after inventory reserved stock, right after payments charged a wallet, or partway through compensating an aborted order, orders remained stuck or invisible to recovery.
   - Running multiple `recover` workers concurrently against the same backlog double-refunded wallets, double-released inventory stock, or left orders in conflicting states across the three services.
4. **Deadlocks, partial reservations, and negative balances under concurrent multi-SKU checkout:**
   - Concurrent orders buying overlapping multi-SKU bundles in different item orderings hit database deadlocks or leaked partial reservations.
   - Concurrent charges against the same customer wallet drove balances negative, and insufficient-funds rejections did not always cleanly release reserved stock.
5. **Lost reservations and payment records after PostgreSQL restarts:**
   - After abrupt PostgreSQL restarts on the inventory or payments database, committed reservations, charges, refunds, or cancel records were lost, causing audit mismatches and duplicate side effects on replay.
6. **False-green verification:**
   - `verify` exited `0` with `ok: true` even when the inventory database or the payments database disagreed with the coordinator (for example, an `aborted` order still holding reserved stock or an unrefunded charge, or a `confirmed` order missing a committed reservation or completed charge).

## Task

Investigate `checkout_saga/` and fix the underlying defects across the inventory service, payments service, coordinator, and verifier so the system upholds all durability, idempotency, concurrency, crash-recovery, and three-way reconciliation invariants without breaking the HTTP/CLI contracts or existing smoke tests.

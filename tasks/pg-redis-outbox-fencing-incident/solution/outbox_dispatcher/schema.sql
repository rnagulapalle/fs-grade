CREATE SEQUENCE IF NOT EXISTS dispatch_epoch_seq START 1;

CREATE TABLE IF NOT EXISTS orders (
    entity_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    delivered_status TEXT,
    delivered_version INTEGER NOT NULL DEFAULT 0,
    last_writer_epoch BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE orders ADD COLUMN IF NOT EXISTS last_writer_epoch BIGINT NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id TEXT PRIMARY KEY,
    entity_id TEXT NOT NULL REFERENCES orders(entity_id),
    status TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    dispatch_status TEXT NOT NULL DEFAULT 'pending',
    worker_id TEXT,
    writer_epoch BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,
    idempotency_key TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    delivered_at TIMESTAMPTZ,
    UNIQUE (entity_id, version)
);

ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS writer_epoch BIGINT NOT NULL DEFAULT 0;
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ;
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS idempotency_key TEXT;
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS attempts INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_outbox_dispatch_order
    ON outbox_events (entity_id, version, event_id)
    WHERE dispatch_status <> 'delivered';

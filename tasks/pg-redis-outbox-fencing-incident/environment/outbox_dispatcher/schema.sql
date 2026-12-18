CREATE TABLE IF NOT EXISTS orders (
    entity_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    version INTEGER NOT NULL,
    amount_cents BIGINT NOT NULL,
    delivered_status TEXT,
    delivered_version INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id TEXT PRIMARY KEY,
    entity_id TEXT NOT NULL,
    status TEXT NOT NULL,
    version INTEGER NOT NULL,
    amount_cents BIGINT NOT NULL,
    dispatch_status TEXT NOT NULL DEFAULT 'pending',
    worker_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    delivered_at TIMESTAMPTZ
);

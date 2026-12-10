CREATE TABLE IF NOT EXISTS accounts (
    account_id TEXT PRIMARY KEY,
    initial_balance_cents BIGINT NOT NULL CHECK (initial_balance_cents >= 0),
    balance_cents BIGINT NOT NULL CHECK (balance_cents >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS transfers (
    transfer_id TEXT PRIMARY KEY,
    client_ref TEXT NOT NULL UNIQUE,
    from_account TEXT NOT NULL REFERENCES accounts(account_id),
    to_account TEXT NOT NULL REFERENCES accounts(account_id),
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'SETTLED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    settled_at TIMESTAMPTZ,
    CHECK (from_account <> to_account)
);

CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id BIGSERIAL PRIMARY KEY,
    transfer_id TEXT NOT NULL REFERENCES transfers(transfer_id),
    account_id TEXT NOT NULL REFERENCES accounts(account_id),
    side TEXT NOT NULL CHECK (side IN ('DEBIT', 'CREDIT')),
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (transfer_id, side)
);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id BIGSERIAL PRIMARY KEY,
    transfer_id TEXT NOT NULL UNIQUE REFERENCES transfers(transfer_id),
    payload JSONB NOT NULL,
    published BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS settlement_batches (
    batch_id BIGSERIAL PRIMARY KEY,
    batch_key TEXT NOT NULL UNIQUE,
    transfer_count INT NOT NULL DEFAULT 0,
    total_cents BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS batch_items (
    batch_id BIGINT NOT NULL REFERENCES settlement_batches(batch_id),
    transfer_id TEXT NOT NULL UNIQUE REFERENCES transfers(transfer_id),
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0)
);

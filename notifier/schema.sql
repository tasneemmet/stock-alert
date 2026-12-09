CREATE TABLE IF NOT EXISTS alerts (
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    symbol VARCHAR(16) NOT NULL,
    target_price NUMERIC(14, 4) NOT NULL,
    direction VARCHAR(5) NOT NULL,
    status VARCHAR(10) NOT NULL DEFAULT 'active',
    idempotency_key VARCHAR(100) NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    triggered_at TIMESTAMPTZ NULL,
    CONSTRAINT alerts_user_id_idempotency_key_unique UNIQUE (user_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS alerts_symbol_status_index ON alerts (symbol, status);

CREATE TABLE IF NOT EXISTS outbox (
    id BIGSERIAL PRIMARY KEY,
    alert_id BIGINT NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    payload JSONB NOT NULL,
    processed_at TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS outbox_processed_at_index ON outbox (processed_at);

CREATE TABLE IF NOT EXISTS notifications (
    id BIGSERIAL PRIMARY KEY,
    alert_id BIGINT NOT NULL UNIQUE REFERENCES alerts(id) ON DELETE CASCADE,
    user_id BIGINT NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(10) NOT NULL DEFAULT 'pending',
    price_ts BIGINT NOT NULL,
    sent_at TIMESTAMPTZ NULL
);
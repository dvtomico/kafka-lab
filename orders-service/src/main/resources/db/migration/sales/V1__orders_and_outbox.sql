CREATE TABLE sales.orders (
    id UUID PRIMARY KEY,
    customer_id UUID NOT NULL,
    total_cents BIGINT NOT NULL CHECK (total_cents > 0),
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE sales.outbox (
    event_id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE REFERENCES sales.orders (id),
    payload BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ
);

CREATE INDEX outbox_pending_idx ON sales.outbox (created_at, event_id)
    WHERE published_at IS NULL;

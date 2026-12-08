CREATE TABLE loyalty.inbox (
    event_id UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE loyalty.customer_points (
    customer_id UUID PRIMARY KEY,
    points BIGINT NOT NULL CHECK (points >= 0)
);

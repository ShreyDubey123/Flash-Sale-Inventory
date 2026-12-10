CREATE TABLE payment_events (
    provider_event_id TEXT PRIMARY KEY, -- dedupes duplicate callbacks
    order_id UUID NOT NULL REFERENCES orders(id),
    result TEXT NOT NULL CHECK (result IN ('SUCCESS','FAILURE')),
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

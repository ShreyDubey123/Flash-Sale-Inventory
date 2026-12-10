CREATE TABLE sales (
    id BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('DRAFT','OPEN','PAUSED','CLOSED')),
    epoch INT NOT NULL DEFAULT 1,
    hold_seconds INT NOT NULL DEFAULT 300,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Authoritative master inventory: every ticket that exists for a sale.
CREATE TABLE tickets (
    ticket_id VARCHAR(32) PRIMARY KEY,
    sale_id BIGINT NOT NULL REFERENCES sales(id)
);

CREATE INDEX ix_tickets_sale ON tickets(sale_id);

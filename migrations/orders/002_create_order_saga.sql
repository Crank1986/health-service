CREATE TABLE order_sagas (
    order_id BIGINT PRIMARY KEY REFERENCES orders(id),
    product_id BIGINT NOT NULL CHECK (product_id > 0),
    quantity BIGINT NOT NULL CHECK (quantity > 0),
    slot_id BIGINT NOT NULL CHECK (slot_id > 0),
    phase TEXT NOT NULL CHECK (phase IN (
        'awaiting_payment', 'awaiting_stock', 'awaiting_courier',
        'awaiting_stock_release', 'awaiting_refund', 'completed', 'rejected'
    )),
    expected_command_id UUID UNIQUE,
    decline_reason TEXT,
    CHECK ((phase IN ('completed', 'rejected')) = (expected_command_id is NULL))
);

CREATE TABLE order_saga_outbox (
    command_id UUID PRIMARY KEY,
    order_id BIGINT NOT NULL REFERENCES orders(id),
    routing_key TEXT NOT NULL,
    body JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX order_saga_outbox_delivery_idx
    ON order_saga_outbox (created_at, command_id);

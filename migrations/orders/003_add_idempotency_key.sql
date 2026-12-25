ALTER TABLE orders
    ADD COLUMN idempotency_key TEXT,
    ADD CONSTRAINT idempotency_key_user_id_key
        UNIQUE (idempotency_key, user_id);

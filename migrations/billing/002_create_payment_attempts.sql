CREATE TABLE payment_attempts (
    -- На один заказ докускается одна попытка оплаты
    order_id BIGINT PRIMARY KEY CHECK (order_id > 0),
    user_id BIGINT NOT NULL REFERENCES accounts(user_id),
    amount BIGINT NOT NULL CONSTRAINT payment_attempts_amount_positive CHECK (amount > 0),
    paid BOOLEAN NOT NULL,

    --UUID входящего заказа и UUID отдельного события с результатом
    source_event_id UUID NOT NULL UNIQUE,
    result_event_id UUID NOT NULL UNIQUE,
    result_occurred_at TIMESTAMPTZ NOT NULL
);
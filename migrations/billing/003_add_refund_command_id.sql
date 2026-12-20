ALTER TABLE payment_attempts
    ADD COLUMN refund_command_id UUID,
    ADD CONSTRAINT payment_attempts_refund_command_id_key
        UNIQUE (refund_command_id),
    ADD CONSTRAINT payment_attempts_refund_requires_payment
        CHECK (refund_command_id IS NULL OR paid);

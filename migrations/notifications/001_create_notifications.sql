CREATE TABLE notifications (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id BIGINT NOT NULL CHECK (user_id > 0),
    order_id BIGINT NOT NULL CHECK (order_id > 0),
    email TEXT NOT NULL,
    subject TEXT NOT NULL,
    body TEXT NOT NULL,

    -- тут мы сохраняем источник письма и защищаем от повторных доставок
    payment_event_id UUID NOT NULL UNIQUE,
    payment_event_type TEXT NOT NULL
        CHECK (payment_event_type IN ('PaymentSucceeded', 'PaymentFailed')),

    UNIQUE (order_id, payment_event_type)
);

-- Для списка сообщений пользователья в порядке айди делаем индекс
CREATE INDEX notifications_user_id_id_idx ON notifications (user_id, id);

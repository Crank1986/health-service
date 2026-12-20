CREATE TABLE orders (
    --PostgreSQL выдаёт ID при создании заказа
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id BIGINT NOT NULL CHECK (user_id > 0),
    price BIGINT NOT NULL CHECK (price > 0),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'paid', 'rejected')),
    reason TEXT CHECK (reason = 'insufficient_funds'),

    -- Из этих полей соберём исходящее событие OrderCreated
    created_event_id UUID NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    -- заполним при применении результата от биллинга
    payment_event_id UUID UNIQUE,

    CHECK ((status = 'rejected') = (reason IS NOT NULL)),
    CHECK ((status = 'pending') = (payment_event_id IS NULL))
);
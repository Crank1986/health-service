CREATE TABLE courier_reservations (
    order_id BIGINT PRIMARY KEY CHECK (order_id > 0),
    reserve_command_id UUID NOT NULL UNIQUE,
    slot_id BIGINT NOT NULL CHECK (slot_id > 0),
    reserved BOOLEAN NOT NULL
);

CREATE TABLE courier_slots (
    slot_id BIGINT PRIMARY KEY CHECK (slot_id > 0),
    courier_id BIGINT NOT NULL CHECK (courier_id > 0),
    starts_at TIMESTAMPTZ NOT NULL,
    ends_at TIMESTAMPTZ NOT NULL CHECK (ends_at > starts_at),
    reserved_order_id BIGINT UNIQUE REFERENCES courier_reservations(order_id),
    UNIQUE (courier_id, starts_at)
);

INSERT INTO courier_slots (slot_id, courier_id, starts_at, ends_at)
VALUES
    (1001, 1, '2030-01-15 10:00:00+00', '2030-01-15 11:00:00+00'),
    (1002, 1, '2030-01-15 11:00:00+00', '2030-01-15 12:00:00+00'),
    (1003, 2, '2030-01-15 10:00:00+00', '2030-01-15 11:00:00+00');
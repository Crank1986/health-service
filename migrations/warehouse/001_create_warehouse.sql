CREATE TABLE warehouse_stock (
    product_id BIGINT PRIMARY KEY CHECK (product_id > 0),
    available BIGINT NOT NULL CHECK (available >= 0)
);

CREATE TABLE stock_reservations (
    order_id BIGINT PRIMARY KEY CHECK (order_id > 0),
    reserve_command_id UUID NOT NULL UNIQUE,
    product_id BIGINT NOT NULL CHECK (product_id > 0),
    quantity BIGINT NOT NULL CHECK (quantity > 0),
    reserved BOOLEAN NOT NULL,
    release_command_id UUID,
    CONSTRAINT stock_reservations_release_command_id_key
        UNIQUE (release_command_id),
    CHECK (release_command_id IS NULL OR reserved)
);

INSERT INTO warehouse_stock (product_id, available)
VALUES (101, 10), (102, 0);

CREATE TABLE orders_read (
    id INTEGER PRIMARY KEY,
    customer VARCHAR(100),
    amount NUMERIC(10,2),
    status VARCHAR(20),
    created_at TIMESTAMP,
    updated_at TIMESTAMP
);

CREATE TABLE orders_read_2 (
    id INTEGER PRIMARY KEY,
    customer VARCHAR(100),
    status VARCHAR(20)
);
CREATE SCHEMA n21;
CREATE TABLE n21.orders (id integer PRIMARY KEY);
CREATE TABLE n21.items (
    id integer PRIMARY KEY,
    order_id integer NOT NULL REFERENCES n21.orders(id) ON DELETE CASCADE
);
INSERT INTO n21.orders (id) VALUES (7);
INSERT INTO n21.items (id, order_id) VALUES (71, 7);

CREATE TABLE n21.customers (id integer PRIMARY KEY);
CREATE TABLE n21.customer_orders (
    id integer PRIMARY KEY,
    billing_id integer REFERENCES n21.customers(id) ON DELETE SET NULL,
    shipping_id integer REFERENCES n21.customers(id) ON DELETE SET NULL
);
INSERT INTO n21.customers (id) VALUES (9);
INSERT INTO n21.customer_orders (id, billing_id, shipping_id) VALUES (7, 9, 9);

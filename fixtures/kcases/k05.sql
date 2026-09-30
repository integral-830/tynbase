BEGIN;
UPDATE orders SET status = 1 WHERE id = 7;
INSERT INTO orders (id, status, pad) VALUES (10, NULL, 'x');
DELETE FROM orders WHERE id = 10;
COMMIT;

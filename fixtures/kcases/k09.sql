BEGIN;
UPDATE orders SET status = 1 WHERE id = 7;
INSERT INTO orders (id, status, pad) VALUES (8, 1, 'x') ON CONFLICT DO NOTHING;
COMMIT;

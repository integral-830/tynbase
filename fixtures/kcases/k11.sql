BEGIN;
UPDATE orders SET status = 1 WHERE id = 7;
UPDATE orders SET id = 10 WHERE id = 8;
UPDATE orders SET id = 8 WHERE id = 10;
COMMIT;

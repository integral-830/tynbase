BEGIN;
UPDATE orders SET status = 1 WHERE id = 7;
UPDATE orders SET status = status WHERE id = 8;
COMMIT;

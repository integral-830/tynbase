BEGIN;
UPDATE orders SET status = 1 WHERE id = 7;
DELETE FROM orders WHERE id = 9;
COMMIT;

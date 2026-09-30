BEGIN;
UPDATE orders SET status = 1 WHERE id = 8;
ROLLBACK;
BEGIN;
UPDATE orders SET status = 1 WHERE id = 7;
COMMIT;

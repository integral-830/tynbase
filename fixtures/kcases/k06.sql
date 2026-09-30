BEGIN;
UPDATE orders SET status = 1 WHERE id = 7;
SAVEPOINT before_order_8;
UPDATE orders SET status = 1 WHERE id = 8;
ROLLBACK TO SAVEPOINT before_order_8;
COMMIT;

-- K02 without both writes to order 8. The audit check must reject it.
BEGIN;
UPDATE orders SET status = 1 WHERE id = 7;
COMMIT;

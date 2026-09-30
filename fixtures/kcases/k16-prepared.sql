-- Order 7 is finished. The write to order 8 stays unresolved until the runner rolls it back.
UPDATE orders SET status = 1 WHERE id = 7;
BEGIN;
UPDATE orders SET status = 1 WHERE id = 8;
PREPARE TRANSACTION 'tyn_k16';

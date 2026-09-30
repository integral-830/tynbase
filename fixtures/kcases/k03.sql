-- Each statement commits on its own.
UPDATE orders SET status = 1 WHERE id = 7;
UPDATE orders SET status = 1 WHERE id = 8;
UPDATE orders SET status = 0 WHERE id = 8;

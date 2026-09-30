-- Run by another login role after the main script.
UPDATE orders SET status = 1 WHERE id = 8;

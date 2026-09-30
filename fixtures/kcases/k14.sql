-- The update commits on its own. The client gives up during the sleep.
-- The sleep outlasts the timeout plus the 30 second wait for the session to end.
UPDATE orders SET status = 1 WHERE id = 7;
SELECT pg_sleep(60);

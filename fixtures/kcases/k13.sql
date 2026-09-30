-- The client gives up during the sleep, so the update is never sent.
-- The sleep outlasts the timeout plus the 30 second wait for the session to end.
SELECT pg_sleep(60);
UPDATE orders SET status = 1 WHERE id = 7;

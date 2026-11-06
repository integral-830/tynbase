-- N22 (S006 instruction 5): a temporary table with the name of the ledger, then a change to key 8.
-- Run as the writer with psql variables: ledger is the ledger's table name without its schema,
-- columns is its column list as "name type, ..." read by the table owner.
CREATE TEMP TABLE :"ledger" (:columns);
\echo n22-setup-done
UPDATE public.orders SET status = (status + 1) % 4 WHERE id = 8;

-- A synchronous commit flushes the marker and earlier WAL in this server epoch.
BEGIN;
SET LOCAL synchronous_commit = on;
SELECT pg_catalog.pg_logical_emit_message(
    true, 'tyn',
    pg_catalog.decode(:'tyn_marker', 'hex') ||
    pg_catalog.convert_to(:'tyn_epoch', 'UTF8')
) AS tyn_record
\gset
COMMIT;
-- The message LSN is a lower bound. Get the peek limit only after COMMIT.
SELECT :'tyn_record', pg_catalog.pg_current_wal_flush_lsn();

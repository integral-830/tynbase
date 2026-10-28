-- The controller has verified the branch and the inherited slot.
BEGIN;
SET LOCAL synchronous_commit = on;
SELECT pg_catalog.pg_logical_emit_message(
    true, 'tyn',
    pg_catalog.decode(:'tyn_marker', 'hex') ||
    pg_catalog.convert_to(:'tyn_epoch', 'UTF8')
) AS tyn_record
\gset
COMMIT;
SELECT :'tyn_epoch', :'tyn_record';

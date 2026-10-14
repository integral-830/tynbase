-- Number of user tables, TOAST tables included, with a page that is not all-frozen.
CREATE EXTENSION pg_visibility;
SELECT count(*)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
CROSS JOIN LATERAL unnest(ARRAY[c.oid, nullif(c.reltoastrelid, 0)]) AS part(rel)
CROSS JOIN LATERAL pg_visibility_map_summary(part.rel) AS v
WHERE c.relkind IN ('r', 'm') AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
  AND part.rel IS NOT NULL
  AND v.all_frozen < pg_relation_size(part.rel) / current_setting('block_size')::int;
DROP EXTENSION pg_visibility;
-- Creating and dropping it wrote to the catalogs.
VACUUM (FREEZE);

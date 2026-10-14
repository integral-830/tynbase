-- The covered tables, as the manifest lists them.
SELECT json_agg(t ORDER BY t.schema, t.name) FROM (
  SELECT n.nspname AS schema, c.relname AS name, c.oid::bigint AS object_id,
         ARRAY(SELECT a.attname FROM pg_index i
               CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(num, ord)
               JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.num
               WHERE i.indrelid = c.oid AND i.indisprimary AND k.ord <= i.indnkeyatts ORDER BY k.ord) AS key_columns,
         (SELECT p.oid::regclass::text FROM pg_class p
          WHERE c.relispartition AND p.oid = pg_partition_root(c.oid)) AS partition_root,
         coalesce((xpath('/row/w/text()', query_to_xml(format(
           'SELECT max(pg_column_size(r.*)) AS w FROM ONLY %s AS r', c.oid::regclass), false, true, '')))[1]::text, '0')::bigint
           AS widest_row_bytes
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE c.relkind = 'r' AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'tyn_scratch')
) AS t;

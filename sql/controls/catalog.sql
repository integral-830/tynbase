-- Run as the controller after seed preparation and final VACUUM, before publishing the seed.
-- Save this result as manifest evidence; rerun against the same identities before seal.
\set ON_ERROR_STOP on
BEGIN READ ONLY;
SET LOCAL search_path = pg_catalog, pg_temp;
WITH private AS (
  SELECT oid FROM pg_namespace WHERE oid = 'tyn_capture'::regnamespace
), versions AS (
  SELECT 'schema' AS kind, n.oid::bigint AS object_oid,  -- JSON shows an oid as text and a bigint as a number
         n.xmin::text AS row_xmin, n.ctid::text AS row_position,
         jsonb_build_object('name', n.nspname, 'owner', n.nspowner, 'acl', n.nspacl) AS definition
  FROM pg_namespace AS n JOIN private AS p ON p.oid = n.oid
  UNION ALL
  SELECT 'relation', c.oid::bigint, c.xmin::text, c.ctid::text,
         jsonb_build_object('name', c.relname, 'owner', c.relowner, 'kind', c.relkind,
                            'persistence', c.relpersistence, 'acl', c.relacl, 'options', c.reloptions)
  FROM pg_class AS c JOIN private AS p ON p.oid = c.relnamespace
  UNION ALL
  SELECT 'function', f.oid::bigint, f.xmin::text, f.ctid::text,
         jsonb_build_object('name', f.proname, 'owner', f.proowner, 'definer', f.prosecdef,
                            'config', f.proconfig, 'acl', f.proacl, 'definition', pg_get_functiondef(f.oid))
  FROM pg_proc AS f JOIN private AS p ON p.oid = f.pronamespace
  UNION ALL
  SELECT 'trigger', t.oid::bigint, t.xmin::text, t.ctid::text,
         jsonb_build_object('name', t.tgname, 'relation', t.tgrelid, 'function', t.tgfoid,
                            'enabled', t.tgenabled, 'type', t.tgtype,
                            'old_table', t.tgoldtable, 'new_table', t.tgnewtable)
  FROM pg_trigger AS t
  JOIN pg_proc AS f ON f.oid = t.tgfoid JOIN private AS p ON p.oid = f.pronamespace
  UNION ALL
  SELECT 'owner', a.oid::bigint, a.xmin::text, a.ctid::text,
         jsonb_build_object('name', a.rolname, 'login', a.rolcanlogin, 'superuser', a.rolsuper,
                            'createrole', a.rolcreaterole, 'createdb', a.rolcreatedb,
                            'replication', a.rolreplication, 'bypassrls', a.rolbypassrls)
  FROM pg_authid AS a WHERE a.oid = 'tyn_ledger_owner'::regrole
)
SELECT jsonb_build_object(
  'installation', (SELECT to_jsonb(i) FROM tyn_capture.installation AS i),
  'relations', (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.relation_oid) FROM tyn_capture.relations AS r),
  'catalog_versions', (SELECT jsonb_agg(to_jsonb(v) ORDER BY v.kind, v.object_oid) FROM versions AS v)
);
COMMIT;

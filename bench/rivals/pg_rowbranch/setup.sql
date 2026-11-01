-- Only an already provisioned disposable PostgreSQL 18 extension host is supported.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
DO $guard$
BEGIN
  IF current_database() !~ '^tyn_r5_[a-z0-9_]+$'
     OR current_setting('server_version_num')::integer / 10000 <> 18
     OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname = current_user AND rolsuper)
     OR NOT EXISTS (SELECT FROM pg_extension WHERE extname = 'pg_rowbranch')
     OR NOT EXISTS (SELECT FROM unnest(string_to_array(current_setting('shared_preload_libraries'), ',')) AS lib
                    WHERE trim(lib) = 'pg_rowbranch') THEN
    RAISE EXCEPTION 'disposable PostgreSQL 18 host with pg_rowbranch already loaded is required';
  END IF;
  IF NOT EXISTS (
    SELECT FROM pg_class c JOIN pg_index i ON i.indrelid = c.oid
    WHERE c.oid = 'public.orders'::regclass AND c.relkind = 'r'
      AND c.relpersistence = 'p' AND NOT c.relispartition AND i.indisprimary
  ) OR EXISTS (SELECT FROM pg_inherits
               WHERE inhrelid = 'public.orders'::regclass OR inhparent = 'public.orders'::regclass) THEN
    RAISE EXCEPTION 'orders must be an ordinary supported keyed table';
  END IF;
  IF (SELECT count(*) FROM public.orders WHERE id IN (7,8) AND status = 0) <> 2
     OR EXISTS (SELECT FROM public.orders WHERE id = 10) THEN
    RAISE EXCEPTION 'fixture is not fresh';
  END IF;
END
$guard$;
SELECT rowbranch.enable('public.orders'::regclass);
SELECT rowbranch.create_branch('tyn_case', 'main');
COMMIT;

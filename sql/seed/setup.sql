-- Set in the seed, so every branch starts with it (S002 instructions 3 and 4, worker privileges).
-- Runs as tyn_control in the loaded database. tyn_control is the bootstrap superuser.
\if :{?capture_log}
\else
  \set capture_log true
\endif
CREATE ROLE tyn_owner NOLOGIN;
-- LOGIN is granted per attempt, when a branch starts.
CREATE ROLE tyn_agent NOLOGIN CONNECTION LIMIT 50;
CREATE SCHEMA tyn_scratch;
GRANT USAGE, CREATE ON SCHEMA tyn_scratch TO tyn_agent;

DO $$
DECLARE t record;
BEGIN
  IF EXISTS (SELECT 1 FROM pg_class WHERE relpersistence = 'u') THEN
    RAISE EXCEPTION 'unlogged relations are not supported: their changes are not in the log';
  END IF;
  -- A definer function runs with its owner's rights, and PUBLIC may execute it by default.
  IF EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
             JOIN pg_roles o ON o.oid = p.proowner
             WHERE p.prosecdef AND n.nspname NOT IN ('pg_catalog', 'information_schema')
               AND (o.rolsuper OR NOT EXISTS (
                    SELECT 1 FROM unnest(p.proconfig) AS s WHERE s LIKE 'search_path=%'))) THEN
    RAISE EXCEPTION 'a SECURITY DEFINER function has a superuser owner or no fixed search_path';
  END IF;
  IF EXISTS (SELECT 1 FROM pg_extension WHERE extname IN ('dblink', 'pg_cron'))
     OR EXISTS (SELECT 1 FROM pg_foreign_data_wrapper)
     OR EXISTS (SELECT 1 FROM pg_language WHERE NOT lanpltrusted AND lanname NOT IN ('internal', 'c')) THEN
    RAISE EXCEPTION 'untrusted languages, dblink, foreign data wrappers and pg_cron are not allowed';
  END IF;
  FOR t IN SELECT c.oid::regclass AS rel, c.relkind, n.nspname
           FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE c.relkind IN ('r', 'p')
             AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'tyn_scratch')
  LOOP
    EXECUTE format('ALTER TABLE %s OWNER TO tyn_owner', t.rel);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON %s TO tyn_agent', t.rel);
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO tyn_agent', t.nspname);
    -- Foreign key checks and actions run as the owner of a table, which must reach the other one by name.
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO tyn_owner', t.nspname);
    IF t.relkind = 'r' THEN
      EXECUTE format('ALTER TABLE %s REPLICA IDENTITY FULL', t.rel);
    END IF;
  END LOOP;
  FOR t IN SELECT c.oid::regclass AS rel FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE c.relkind = 'S' AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'tyn_scratch')
  LOOP
    EXECUTE format('GRANT USAGE ON SEQUENCE %s TO tyn_agent', t.rel);
  END LOOP;

  FOR t IN SELECT datname FROM pg_database LOOP
    EXECUTE format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC', t.datname);
  END LOOP;
  EXECUTE format('GRANT CONNECT ON DATABASE %I TO tyn_agent', current_database());
  EXECUTE format('REVOKE CREATE ON DATABASE %I FROM PUBLIC', current_database());
END $$;

\if :capture_log
DO $$
DECLARE names text;
BEGIN
  -- An explicit list, with partition roots in the publication.
  SELECT string_agg(c.oid::regclass::text, ', ' ORDER BY c.oid::regclass::text) INTO names
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition
    AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'tyn_scratch');
  IF names IS NULL THEN
    RAISE EXCEPTION 'no table to cover';
  END IF;
  EXECUTE 'CREATE PUBLICATION tyn_all FOR TABLE ' || names ||
          ' WITH (publish_generated_columns = stored, publish_via_partition_root = false)';
END $$;
\endif

REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, text, boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, bytea, boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION lo_creat(integer), lo_create(oid), lo_from_bytea(oid, bytea) FROM PUBLIC;

VACUUM (FREEZE, ANALYZE);

-- Run with psql -X on the private worker socket, initially as tyn_control.
-- Pass capture_kind, system_identifier and start_position from the verified manifest.
-- The caller checks the seed digests before running this script and destroys the
-- clone on failure. Keep both logins restricted to local peer authentication.
\set ON_ERROR_STOP on

BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;

WITH startup AS (
  SELECT CASE
    WHEN session_user <> 'tyn_control' OR current_user <> 'tyn_control'
      OR system_user IS NULL OR system_user NOT LIKE 'peer:%'
      THEN 'controller login must use peer authentication'
    WHEN :'capture_kind' NOT IN ('log', 'off', 'trigger')
      THEN 'unsupported capture kind'
    WHEN NOT EXISTS (
      SELECT FROM pg_control_system()
      -- PostgreSQL exposes the unsigned manifest identifier as a signed bigint.
      WHERE system_identifier::numeric
        + CASE WHEN system_identifier < 0 THEN 18446744073709551616 ELSE 0 END
        = :'system_identifier'::numeric
    ) THEN 'wrong system identifier'
    WHEN :'capture_kind' = 'log' AND NOT EXISTS (
      SELECT FROM pg_replication_slots
      WHERE slot_name = 'tyn_ev' AND slot_type = 'logical' AND plugin = 'pgoutput'
        AND database = current_database() AND confirmed_flush_lsn = NULLIF(:'start_position', '')::pg_lsn
        AND NOT active AND NOT temporary AND invalidation_reason IS NULL
        AND wal_status IN ('reserved', 'extended')
    ) THEN 'worker does not have the inherited evidence slot at C0'
    WHEN :'capture_kind' <> 'log' AND (
      current_setting('wal_level') <> 'replica'
      OR EXISTS (SELECT FROM pg_replication_slots)
      OR EXISTS (SELECT FROM pg_publication)
    ) THEN 'replica-mode worker has a slot, publication or unexpected WAL level'
    WHEN (:'capture_kind' = 'off' AND to_regnamespace('tyn_capture') IS NOT NULL)
      OR (:'capture_kind' = 'trigger' AND to_regnamespace('tyn_capture') IS NULL)
      THEN 'worker capture schema differs from the seed mode'
    WHEN NOT EXISTS (
      SELECT FROM pg_authid AS agent
      WHERE rolname = 'tyn_agent' AND rolconnlimit = 50
        AND NOT (rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls)
        AND rolpassword IS NULL AND rolvaliduntil IS NULL
        AND NOT EXISTS (
          SELECT FROM pg_auth_members WHERE member = agent.oid OR roleid = agent.oid
        )
    ) OR EXISTS (
      SELECT FROM pg_authid WHERE rolcanlogin AND rolname <> 'tyn_control'
    ) THEN 'unsafe worker roles'
  END AS reason
)
SELECT reason IS NULL AS startup_ok, coalesce(reason, '') AS startup_error FROM startup
\gset
\if :startup_ok
  ALTER ROLE tyn_agent LOGIN;
  COMMIT;
\else
  \warn :startup_error
  DO $$ BEGIN RAISE EXCEPTION 'seed_mismatch'; END $$;
\endif

\connect -reuse-previous=on - tyn_agent
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL synchronous_commit = on;
SELECT session_user = 'tyn_agent' AND current_user = 'tyn_agent'
       AND coalesce(system_user LIKE 'peer:%', false) AS agent_login
\gset
\if :agent_login
  CREATE TABLE tyn_scratch.ready (probe uuid PRIMARY KEY);
  INSERT INTO tyn_scratch.ready VALUES (gen_random_uuid()) RETURNING probe
  \gset
  COMMIT;
\else
  DO $$ BEGIN RAISE EXCEPTION 'worker control write requires an agent peer login'; END $$;
\endif

\connect -reuse-previous=on - tyn_agent
SET search_path = pg_catalog, pg_temp;
SELECT session_user = 'tyn_agent' AND current_user = 'tyn_agent'
       AND coalesce(system_user LIKE 'peer:%', false)
       AND EXISTS (SELECT FROM tyn_scratch.ready WHERE probe = :'probe'::uuid) AS probe_found
\gset
\if :probe_found
\else
  DO $$ BEGIN RAISE EXCEPTION 'worker control write was not visible in a fresh agent session'; END $$;
\endif

-- Run once as the seed controller, after loading the application and creating tyn_agent.
-- The caller supplies the scratch namespace OID from the seed build, rather than a name filter.
\set ON_ERROR_STOP on
\if :{?scratch_schema_oid}
\else
  \set scratch_schema_oid 0
\endif

BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
SELECT set_config('tyn_install.mode', :'capture_mode', true),
       set_config('tyn_install.scratch', :'scratch_schema_oid', true);

DO $preflight$
BEGIN
  IF current_setting('tyn_install.mode') NOT IN ('key', 'append', 'summary') THEN
    RAISE EXCEPTION 'unknown ledger mode';
  END IF;
  IF NOT EXISTS (SELECT FROM pg_namespace
                 WHERE oid = current_setting('tyn_install.scratch')::oid AND nspname = 'tyn_scratch') THEN
    RAISE EXCEPTION 'the recorded scratch namespace is required';
  END IF;
  IF current_setting('wal_level') <> 'replica'
     OR EXISTS (SELECT FROM pg_replication_slots WHERE slot_type = 'logical')
     OR EXISTS (SELECT FROM pg_publication) THEN
    RAISE EXCEPTION 'a trigger seed needs wal_level=replica, without a decoding slot or publication';
  END IF;
  IF EXISTS (SELECT FROM pg_catalog.pg_foreign_table) THEN
    RAISE EXCEPTION 'foreign tables are not eligible for trigger capture';
  END IF;
  IF EXISTS (
    SELECT FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE c.relkind IN ('r', 'p') AND c.relpersistence = 'u'
      AND n.nspname NOT IN ('pg_catalog', 'information_schema')
      AND n.oid <> current_setting('tyn_install.scratch')::oid
  ) THEN
    RAISE EXCEPTION 'unlogged application tables are not eligible';
  END IF;
  IF EXISTS (
    SELECT FROM pg_class AS c
    JOIN pg_class AS root ON root.oid = pg_partition_root(c.oid)::oid
    WHERE c.relispartition AND c.relpersistence = 'p'
      AND (c.relnamespace = current_setting('tyn_install.scratch')::oid)
       <> (root.relnamespace = current_setting('tyn_install.scratch')::oid)
  ) THEN
    RAISE EXCEPTION 'a partition hierarchy crosses the scratch boundary';
  END IF;
END
$preflight$;

CREATE ROLE tyn_ledger_owner NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
CREATE SCHEMA tyn_capture AUTHORIZATION tyn_ledger_owner;
REVOKE ALL ON SCHEMA tyn_capture FROM PUBLIC, tyn_agent;

CREATE TABLE tyn_capture.installation (
  mode text PRIMARY KEY CHECK (mode IN ('key', 'append', 'summary')),
  scratch_namespace oid NOT NULL
);
INSERT INTO tyn_capture.installation
VALUES (current_setting('tyn_install.mode'), current_setting('tyn_install.scratch')::oid);

-- One entry for each statement target. Partition targets share the root's typed ledger.
CREATE TABLE tyn_capture.relations (
  relation_oid oid PRIMARY KEY,
  logical_oid oid NOT NULL,
  ledger_oid oid,
  key_attnums smallint[] NOT NULL DEFAULT '{}',
  usable_key boolean NOT NULL DEFAULT false,
  ambiguous_inheritance boolean NOT NULL DEFAULT false
);
INSERT INTO tyn_capture.relations (relation_oid, logical_oid, ambiguous_inheritance)
SELECT c.oid, coalesce(pg_partition_root(c.oid)::oid, c.oid),
       EXISTS (SELECT FROM pg_inherits AS i JOIN pg_class AS child ON child.oid = i.inhrelid
               WHERE (i.inhparent = c.oid OR i.inhrelid = c.oid) AND NOT child.relispartition)
FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p') AND c.relpersistence = 'p'
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND n.oid <> current_setting('tyn_install.scratch')::oid
  AND n.oid <> 'tyn_capture'::regnamespace;

-- Fail-closed witnesses, written in the same transaction as the application statement.
CREATE TABLE tyn_capture.gaps (
  sequence bigint GENERATED ALWAYS AS IDENTITY,
  transaction_id xid8 NOT NULL,
  relation_oid oid NOT NULL,
  reason text NOT NULL CHECK (reason IN ('no_key_table', 'uncovered_table', 'truncate_unresolved'))
);

-- Controller-only append path. Generation and lineage belong to the marker, not to a user GUC.
CREATE TABLE tyn_capture.markers (
  sequence bigint GENERATED ALWAYS AS IDENTITY,
  version integer NOT NULL DEFAULT 1 CHECK (version = 1),
  kind text NOT NULL CHECK (kind IN ('OPEN', 'FORK', 'SUSPEND', 'RESUME', 'SEAL', 'DDL')),
  attempt_id uuid NOT NULL,
  generation bigint NOT NULL CHECK (generation >= 0),
  nonce bytea NOT NULL CHECK (octet_length(nonce) = 32),
  boot_id uuid NOT NULL,
  pool_load_guid numeric(20,0) NOT NULL CHECK (pool_load_guid BETWEEN 0 AND 18446744073709551615),
  server_start timestamptz NOT NULL,
  parent_attempt_id uuid,
  parent_generation bigint CHECK (parent_generation >= 0),
  details jsonb NOT NULL DEFAULT '{}'::jsonb,
  CHECK ((parent_attempt_id IS NULL) = (parent_generation IS NULL))
);
ALTER TABLE tyn_capture.installation OWNER TO tyn_ledger_owner;
ALTER TABLE tyn_capture.relations OWNER TO tyn_ledger_owner;
ALTER TABLE tyn_capture.gaps OWNER TO tyn_ledger_owner;
ALTER TABLE tyn_capture.markers OWNER TO tyn_ledger_owner;

-- Build one ledger per logical table and static, fully qualified trigger functions per target.
-- Transition relations are bound by the trigger definition; they have no schema qualifier.
DO $install$
DECLARE
  mode text := current_setting('tyn_install.mode');
  root record;
  target record;
  event text;
  ledger text;
  row_type text;
  row_old text;
  row_new text;
  key_numbers smallint[];
  key_definitions text;
  key_columns text;
  old_keys text;
  new_keys text;
  joined_keys text;
  key_join text;
  old_present text;
  new_present text;
  usable boolean;
  function_name text;
  trigger_name text;
  transition_clause text;
  changed text;
  body text;
  statement_sql text;
BEGIN
  IF NOT EXISTS (SELECT FROM tyn_capture.relations) THEN
    RAISE EXCEPTION 'no application relations to capture';
  END IF;

  FOR root IN
    SELECT DISTINCT c.oid, c.relname, n.nspname
    FROM tyn_capture.relations AS r
    JOIN pg_class AS c ON c.oid = r.logical_oid
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    ORDER BY c.oid
  LOOP
    ledger := format('tyn_capture.%I', 'r_' || root.oid);
    row_type := format('%I.%I', root.nspname, root.relname);
    -- Explicit column ordering also handles partitions with a different physical column order.
    SELECT string_agg(format('o.%I', attname), ', ' ORDER BY attnum),
           string_agg(format('n.%I', attname), ', ' ORDER BY attnum)
      INTO row_old, row_new
    FROM pg_attribute
    WHERE attrelid = root.oid AND attnum > 0 AND NOT attisdropped;
    row_old := format('ROW(%s)::%s', row_old, row_type);
    row_new := format('ROW(%s)::%s', row_new, row_type);

    -- Keep key types, modifiers and collations. INCLUDE columns are not part of the key.
    -- A custom/non-default primary-key operator class or different index collation needs an adapter.
    SELECT array_agg(a.attnum ORDER BY k.ord),
           string_agg(format('k%s %s%s NOT NULL', k.ord, format_type(a.atttypid, a.atttypmod),
                             CASE WHEN col.oid IS NULL THEN '' ELSE
                               format(' COLLATE %I.%I', cn.nspname, col.collname) END),
                      ', ' ORDER BY k.ord),
           string_agg(format('k%s', k.ord), ', ' ORDER BY k.ord),
           string_agg(format('o.%I', a.attname), ', ' ORDER BY k.ord),
           string_agg(format('n.%I', a.attname), ', ' ORDER BY k.ord),
           string_agg(format('coalesce(o.%I, n.%I) AS k%s', a.attname, a.attname, k.ord),
                      ', ' ORDER BY k.ord),
           string_agg(format('o.%I = n.%I', a.attname, a.attname), ' AND ' ORDER BY k.ord),
           (array_agg(format('o.%I IS NOT NULL', a.attname) ORDER BY k.ord))[1],
           (array_agg(format('n.%I IS NOT NULL', a.attname) ORDER BY k.ord))[1],
           coalesce(bool_and(a.attnotnull AND opc.opcdefault AND opc.opcnamespace = 'pg_catalog'::regnamespace
                             AND i.indcollation[(k.ord - 1)::integer] = a.attcollation), false)
      INTO key_numbers, key_definitions, key_columns, old_keys, new_keys,
           joined_keys, key_join, old_present, new_present, usable
    FROM pg_index AS i
    CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
    JOIN pg_attribute AS a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
    JOIN pg_opclass AS opc ON opc.oid = i.indclass[(k.ord - 1)::integer]
    LEFT JOIN pg_collation AS col ON col.oid = a.attcollation
    LEFT JOIN pg_namespace AS cn ON cn.oid = col.collnamespace
    WHERE i.indrelid = root.oid AND i.indisprimary AND i.indisvalid AND i.indisready
      AND k.ord <= i.indnkeyatts;

    -- Only schema USAGE is needed for the typed images; grant no application-table privileges.
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO tyn_ledger_owner', root.nspname);
    IF mode = 'append' THEN
      EXECUTE format('CREATE TABLE %s (
        sequence bigint GENERATED ALWAYS AS IDENTITY,
        transaction_id xid8 NOT NULL,
        source_relation oid NOT NULL,
        operation text NOT NULL,
        image_kind text NOT NULL,
        image %s,
        CHECK (operation IN (''INSERT'', ''UPDATE'', ''DELETE'', ''TRUNCATE'')),
        CHECK (image_kind IN (''old'', ''new'', ''truncate'')))', ledger, row_type);
    ELSIF usable AND mode = 'key' THEN
      EXECUTE format('CREATE TABLE %s (%s)', ledger, key_definitions);
    ELSIF usable THEN
      EXECUTE format('CREATE TABLE %s (
        %s, first_image %s, last_image %s,
        first_present boolean NOT NULL, last_present boolean NOT NULL,
        touched boolean NOT NULL DEFAULT true,
        PRIMARY KEY (%s)) WITH (fillfactor=50)',
        ledger, key_definitions, row_type, row_type, key_columns);
    END IF;

    IF mode = 'append' OR usable THEN
      EXECUTE format('ALTER TABLE %s OWNER TO tyn_ledger_owner', ledger);
    END IF;
    UPDATE tyn_capture.relations SET ledger_oid = to_regclass(ledger),
      key_attnums = coalesce(key_numbers, '{}'), usable_key = usable
    WHERE logical_oid = root.oid;

    FOR target IN
      SELECT r.relation_oid, r.ambiguous_inheritance, c.relname, n.nspname
      FROM tyn_capture.relations AS r
      JOIN pg_class AS c ON c.oid = r.relation_oid
      JOIN pg_namespace AS n ON n.oid = c.relnamespace
      WHERE r.logical_oid = root.oid
      ORDER BY r.relation_oid
    LOOP
      FOREACH event IN ARRAY ARRAY['INSERT', 'UPDATE', 'DELETE', 'TRUNCATE']
      LOOP
        function_name := format('tyn_capture.%I', 'capture_' || target.relation_oid || '_' || lower(event));
        trigger_name := 'tyn_capture_' || lower(event);
        transition_clause := CASE event
          WHEN 'INSERT' THEN 'REFERENCING NEW TABLE AS new_rows'
          WHEN 'UPDATE' THEN 'REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows'
          WHEN 'DELETE' THEN 'REFERENCING OLD TABLE AS old_rows'
          ELSE '' END;
        changed := CASE event
          WHEN 'INSERT' THEN 'EXISTS (SELECT FROM new_rows)'
          WHEN 'UPDATE' THEN 'EXISTS (SELECT FROM old_rows) OR EXISTS (SELECT FROM new_rows)'
          WHEN 'DELETE' THEN 'EXISTS (SELECT FROM old_rows)'
          ELSE 'true' END;
        body := format('BEGIN
          IF TG_RELID <> %s::oid OR TG_OP <> %L OR TG_LEVEL <> ''STATEMENT'' OR TG_WHEN <> ''AFTER'' THEN
            RAISE EXCEPTION ''capture trigger attached to the wrong event'';
          END IF;', target.relation_oid, event);

        IF event = 'TRUNCATE' THEN
          -- No transition set exists for TRUNCATE. Refuse certification rather than infer empty keys.
          body := body || format('INSERT INTO tyn_capture.gaps (transaction_id, relation_oid, reason)
            VALUES (pg_catalog.pg_current_xact_id(), %s, ''truncate_unresolved'');', target.relation_oid);
          IF mode = 'append' THEN
            body := body || format('INSERT INTO %s (transaction_id, source_relation, operation, image_kind)
              VALUES (pg_catalog.pg_current_xact_id(), %s, ''TRUNCATE'', ''truncate'');',
              ledger, target.relation_oid);
          ELSIF mode = 'summary' AND usable AND target.relation_oid = root.oid THEN
            body := body || format('UPDATE %s SET last_image = NULL, last_present = false;', ledger);
          END IF;
        ELSE
          IF NOT usable OR target.ambiguous_inheritance THEN
            body := body || format('IF %s THEN
              INSERT INTO tyn_capture.gaps (transaction_id, relation_oid, reason)
              VALUES (pg_catalog.pg_current_xact_id(), %s, %L);
            END IF;', changed, target.relation_oid,
            CASE WHEN target.ambiguous_inheritance THEN 'uncovered_table' ELSE 'no_key_table' END);
          END IF;

          statement_sql := '';
          IF mode = 'append' THEN
            IF event <> 'INSERT' THEN
              statement_sql := format('INSERT INTO %s (transaction_id, source_relation, operation, image_kind, image)
                SELECT pg_catalog.pg_current_xact_id(), %s, %L, ''old'', %s FROM old_rows AS o;',
                ledger, target.relation_oid, event, row_old);
            END IF;
            IF event <> 'DELETE' THEN
              statement_sql := statement_sql || format('INSERT INTO %s
                (transaction_id, source_relation, operation, image_kind, image)
                SELECT pg_catalog.pg_current_xact_id(), %s, %L, ''new'', %s FROM new_rows AS n;',
                ledger, target.relation_oid, event, row_new);
            END IF;
          ELSIF usable AND mode = 'key' THEN
            statement_sql := format('INSERT INTO %s (%s) %s;', ledger, key_columns,
              CASE event
                WHEN 'INSERT' THEN format('SELECT %s FROM new_rows AS n', new_keys)
                WHEN 'UPDATE' THEN format('SELECT %s FROM old_rows AS o UNION ALL SELECT %s FROM new_rows AS n',
                                          old_keys, new_keys)
                ELSE format('SELECT %s FROM old_rows AS o', old_keys) END);
          ELSIF usable THEN
            -- Never pair transition rows by position. The primary key is the join key.
            statement_sql := format('INSERT INTO %s (%s, first_image, last_image, first_present, last_present)
              %s ON CONFLICT (%s) DO UPDATE
              SET last_image = EXCLUDED.last_image, last_present = EXCLUDED.last_present;',
              ledger, key_columns,
              CASE event
                WHEN 'INSERT' THEN format('SELECT %s, NULL::%s, %s, false, true FROM new_rows AS n ORDER BY %s',
                                          new_keys, row_type, row_new, new_keys)
                WHEN 'DELETE' THEN format('SELECT %s, %s, NULL::%s, true, false FROM old_rows AS o ORDER BY %s',
                                          old_keys, row_old, row_type, old_keys)
                ELSE format('SELECT %s,
                      CASE WHEN %s THEN %s END, CASE WHEN %s THEN %s END, %s, %s
                    FROM old_rows AS o FULL OUTER JOIN new_rows AS n ON %s ORDER BY %s',
                    joined_keys, old_present, row_old, new_present, row_new,
                    old_present, new_present, key_join, key_columns) END, key_columns);
          END IF;
          body := body || statement_sql;
        END IF;
        body := body || 'RETURN NULL; END;';
        EXECUTE format('CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
          SET search_path TO pg_catalog, pg_temp AS %L', function_name, body);
        EXECUTE format('ALTER FUNCTION %s() OWNER TO tyn_ledger_owner', function_name);
        EXECUTE format('REVOKE ALL ON FUNCTION %s() FROM PUBLIC, tyn_agent', function_name);
        EXECUTE format('CREATE TRIGGER %I AFTER %s ON %I.%I %s FOR EACH STATEMENT EXECUTE FUNCTION %s()',
          trigger_name, event, target.nspname, target.relname, transition_clause, function_name);
        EXECUTE format('ALTER TABLE %I.%I ENABLE ALWAYS TRIGGER %I', target.nspname, target.relname, trigger_name);
      END LOOP;
    END LOOP;
  END LOOP;
END
$install$;

-- Recheck live tables rather than taking the install-time inventory as proof of coverage.
CREATE VIEW tyn_capture.coverage_gaps AS
WITH live AS (
  SELECT c.oid AS relation_oid,
         coalesce(pg_partition_root(c.oid)::oid, c.oid) AS logical_oid,
         c.relkind IN ('r', 'p') AND c.relpersistence = 'p' AS supported
  FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
  WHERE c.relkind IN ('r', 'p', 'f') AND c.relpersistence <> 't'
    AND n.nspname NOT IN ('pg_catalog', 'information_schema')
    AND n.oid <> (SELECT scratch_namespace FROM tyn_capture.installation)
    AND n.oid <> 'tyn_capture'::regnamespace
), events(name, trigger_type, old_table, new_table) AS (
  VALUES ('insert', 4, NULL::name, 'new_rows'::name),
         ('update', 16, 'old_rows'::name, 'new_rows'::name),
         ('delete', 8, 'old_rows'::name, NULL::name),
         ('truncate', 32, NULL::name, NULL::name)
)
SELECT coalesce(l.relation_oid, r.relation_oid) AS relation_oid,
       'uncovered_table'::text AS reason, NULL::text AS event
FROM live AS l FULL JOIN tyn_capture.relations AS r USING (relation_oid)
WHERE l.relation_oid IS NULL OR r.relation_oid IS NULL OR NOT l.supported
   OR l.logical_oid IS DISTINCT FROM r.logical_oid
UNION ALL
SELECT l.relation_oid, 'uncovered_table', e.name
FROM live AS l JOIN tyn_capture.relations AS r USING (relation_oid)
CROSS JOIN events AS e
WHERE l.supported AND NOT EXISTS (
  SELECT FROM pg_trigger AS t JOIN pg_proc AS p ON p.oid = t.tgfoid
  WHERE t.tgrelid = l.relation_oid AND NOT t.tgisinternal AND t.tgenabled = 'A'
    AND p.pronamespace = 'tyn_capture'::regnamespace
    AND p.proname = 'capture_' || l.relation_oid || '_' || e.name
    AND p.proowner = (SELECT oid FROM pg_roles WHERE rolname = 'tyn_ledger_owner') AND p.prosecdef
    AND p.proconfig = ARRAY['search_path=pg_catalog, pg_temp']
    AND NOT has_function_privilege('tyn_agent', p.oid, 'EXECUTE')
    AND t.tgname = 'tyn_capture_' || e.name AND t.tgtype = e.trigger_type
    AND t.tgoldtable IS NOT DISTINCT FROM e.old_table
    AND t.tgnewtable IS NOT DISTINCT FROM e.new_table
);
ALTER VIEW tyn_capture.coverage_gaps OWNER TO tyn_ledger_owner;

REVOKE ALL ON ALL TABLES IN SCHEMA tyn_capture FROM PUBLIC, tyn_agent;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA tyn_capture FROM PUBLIC, tyn_agent;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA tyn_capture FROM PUBLIC, tyn_agent;

-- Check the installation by identities, including tables the agent cannot write.
DO $validate$
BEGIN
  IF pg_has_role('tyn_agent', 'tyn_ledger_owner', 'MEMBER')
     OR has_schema_privilege('tyn_agent', 'tyn_capture', 'USAGE, CREATE')
     OR EXISTS (
       SELECT FROM pg_class AS c WHERE c.relnamespace = 'tyn_capture'::regnamespace
         AND (c.relowner <> 'tyn_ledger_owner'::regrole
          OR CASE WHEN c.relkind IN ('r', 'v') THEN
               has_table_privilege('tyn_agent', c.oid, 'SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
             WHEN c.relkind = 'S' THEN
               has_sequence_privilege('tyn_agent', c.oid, 'USAGE, SELECT, UPDATE')
             ELSE false END)
     )
     OR EXISTS (
       SELECT FROM pg_proc AS p WHERE p.pronamespace = 'tyn_capture'::regnamespace
         AND (p.proowner <> 'tyn_ledger_owner'::regrole OR NOT p.prosecdef
              OR p.proconfig IS DISTINCT FROM ARRAY['search_path=pg_catalog, pg_temp']
              OR has_function_privilege('tyn_agent', p.oid, 'EXECUTE'))
     ) OR EXISTS (SELECT FROM tyn_capture.coverage_gaps)
     OR EXISTS (
       SELECT FROM pg_trigger AS t JOIN pg_class AS c ON c.oid = t.tgrelid
       WHERE c.relnamespace = 'tyn_capture'::regnamespace AND NOT t.tgisinternal
     ) THEN
    RAISE EXCEPTION 'capture privilege, coverage, or recursion check failed';
  END IF;
END
$validate$;
COMMIT;

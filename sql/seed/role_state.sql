-- Input of role_digest. Login, password and expiry of the agent role are left out,
-- because start and fence change them.
SELECT line FROM (
  SELECT format('role %s %s %s %s %s %s %s %s', rolname, rolsuper, rolcreatedb, rolcreaterole,
                rolreplication, rolbypassrls, rolconnlimit,
                CASE WHEN rolname <> 'tyn_agent' THEN rolcanlogin END) AS line
    FROM pg_roles WHERE rolname NOT LIKE 'pg\_%'
  UNION ALL
  SELECT format('member %s of %s', member::regrole, roleid::regrole) FROM pg_auth_members
  UNION ALL
  SELECT format('database %s %s', datname, datacl) FROM pg_database
  UNION ALL
  SELECT format('schema %s %s %s', nspname, nspowner::regrole, nspacl) FROM pg_namespace
  UNION ALL
  SELECT format('relation %s %s %s', c.oid::regclass, relowner::regrole, relacl)
    FROM pg_class c JOIN pg_namespace n ON n.oid = relnamespace
    WHERE nspname NOT LIKE 'pg\_%' AND nspname NOT IN ('information_schema', 'tyn_scratch')
  UNION ALL
  SELECT format('function %s %s', oid::regprocedure, proacl) FROM pg_proc
    WHERE proacl IS NOT NULL AND pronamespace::regnamespace::text <> 'tyn_scratch'
  UNION ALL
  SELECT format('column %s.%s %s', c.oid::regclass, attname, attacl)
    FROM pg_attribute JOIN pg_class c ON c.oid = attrelid
    WHERE attacl IS NOT NULL AND c.relnamespace::regnamespace::text <> 'tyn_scratch'
  UNION ALL
  SELECT format('setting %s %s %s', setrole, setdatabase, setconfig) FROM pg_db_role_setting
) AS all_lines ORDER BY line COLLATE "C";

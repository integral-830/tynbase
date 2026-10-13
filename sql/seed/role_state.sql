-- Input of role_digest. Login, password and expiry of the agent role are left out,
-- because start and fence change them.
SELECT line FROM (
  SELECT format('role %s %s %s %s %s %s %s', rolname, rolsuper, rolcreatedb, rolcreaterole,
                rolreplication, rolbypassrls, rolconnlimit) AS line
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
    WHERE nspname NOT LIKE 'pg\_%' AND nspname <> 'information_schema'
  UNION ALL
  SELECT format('function %s %s', oid::regprocedure, proacl) FROM pg_proc WHERE proacl IS NOT NULL
) AS all_lines ORDER BY line COLLATE "C";

-- Input of catalog_digest: every user object definition, one line each, in a fixed order.
WITH ns AS (SELECT oid, nspname FROM pg_namespace WHERE nspname NOT LIKE 'pg\_%' AND nspname NOT IN ('information_schema', 'tyn_scratch'))
SELECT line FROM (
  SELECT format('relation %s.%s %s %s %s %s %s %s', nspname, relname, relkind, relreplident, relpersistence,
                relrowsecurity, relforcerowsecurity, pg_get_expr(relpartbound, pg_class.oid)) AS line
    FROM pg_class JOIN ns ON ns.oid = relnamespace
  UNION ALL
  SELECT format('inherits %s %s', inhrelid::regclass, inhparent::regclass)
    FROM pg_inherits JOIN pg_class c ON c.oid = inhrelid JOIN ns ON ns.oid = c.relnamespace
  UNION ALL
  SELECT format('view %s.%s %s', nspname, relname, pg_get_viewdef(pg_class.oid))
    FROM pg_class JOIN ns ON ns.oid = relnamespace WHERE relkind IN ('v', 'm')
  UNION ALL
  SELECT format('policy %s.%s %s %s %s %s %s %s', schemaname, tablename, policyname, permissive, roles, cmd, qual, with_check)
    FROM pg_policies JOIN ns ON ns.nspname = schemaname
  UNION ALL
  SELECT format('rule %s', pg_get_ruledef(r.oid))
    FROM pg_rewrite r JOIN pg_class c ON c.oid = ev_class JOIN ns ON ns.oid = c.relnamespace
    WHERE rulename <> '_RETURN'
  UNION ALL
  SELECT format('column %s.%s.%s %s %s %s %s', nspname, relname, attname, attnum,
                format_type(atttypid, atttypmod), attnotnull, pg_get_expr(adbin, adrelid))
    FROM pg_attribute JOIN pg_class c ON c.oid = attrelid JOIN ns ON ns.oid = relnamespace
    LEFT JOIN pg_attrdef d ON d.adrelid = attrelid AND d.adnum = attnum
    WHERE attnum > 0 AND NOT attisdropped
  UNION ALL
  SELECT format('constraint %s.%s %s', nspname, conname, pg_get_constraintdef(k.oid))
    FROM pg_constraint k JOIN ns ON ns.oid = connamespace
  UNION ALL
  SELECT format('index %s', pg_get_indexdef(indexrelid))
    FROM pg_index JOIN pg_class ON pg_class.oid = indrelid JOIN ns ON ns.oid = relnamespace
  UNION ALL
  SELECT format('trigger %s %s', t.tgenabled, pg_get_triggerdef(t.oid))
    FROM pg_trigger t JOIN pg_class c ON c.oid = tgrelid JOIN ns ON ns.oid = relnamespace
  UNION ALL
  SELECT format('function %s', pg_get_functiondef(p.oid))
    FROM pg_proc p JOIN ns ON ns.oid = pronamespace WHERE prokind <> 'a'
) AS all_lines ORDER BY line COLLATE "C";

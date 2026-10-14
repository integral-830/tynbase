-- Input of publication_digest.
SELECT line FROM (
  SELECT format('publication %s %s %s %s %s %s %s %s', pubname, puballtables, pubinsert, pubupdate,
                pubdelete, pubtruncate, pubviaroot, pubgencols) AS line FROM pg_publication
  UNION ALL
  SELECT format('table %s %s %s %s', p.pubname, r.prrelid::regclass, pg_get_expr(r.prqual, r.prrelid),
                (SELECT string_agg(a.attname, ',' ORDER BY a.attnum) FROM pg_attribute a
                 WHERE a.attrelid = r.prrelid AND a.attnum = ANY (r.prattrs::int2[])))
    FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid
  UNION ALL
  SELECT format('schema %s %s', p.pubname, s.pnnspid::regnamespace)
    FROM pg_publication_namespace s JOIN pg_publication p ON p.oid = s.pnpubid
) AS all_lines ORDER BY line COLLATE "C";

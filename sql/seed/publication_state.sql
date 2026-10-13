-- Input of publication_digest.
SELECT line FROM (
  SELECT format('publication %s %s %s %s %s %s %s %s', pubname, puballtables, pubinsert, pubupdate,
                pubdelete, pubtruncate, pubviaroot, pubgencols) AS line FROM pg_publication
  UNION ALL
  SELECT format('table %s %s', p.pubname, r.prrelid::regclass)
    FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid
) AS all_lines ORDER BY line COLLATE "C";

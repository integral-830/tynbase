-- Run as the controller after fencing writers, using a fresh snapshot.
\set ON_ERROR_STOP on
BEGIN READ ONLY;
SET LOCAL search_path = pg_catalog, pg_temp;
WITH recorded AS (
  SELECT relation_oid, reason, count(*) AS occurrences
  FROM tyn_capture.gaps
  GROUP BY relation_oid, reason
), live AS (
  SELECT relation_oid, reason, event FROM tyn_capture.coverage_gaps
)
SELECT jsonb_build_object(
  'coverage_ok', (SELECT count(*) = 1 FROM tyn_capture.installation)
                 AND NOT EXISTS (SELECT FROM recorded) AND NOT EXISTS (SELECT FROM live),
  'recorded_gaps', coalesce(
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.relation_oid, r.reason) FROM recorded AS r), '[]'::jsonb),
  'live_gaps', coalesce(
    (SELECT jsonb_agg(to_jsonb(l) ORDER BY l.relation_oid, l.event NULLS FIRST) FROM live AS l), '[]'::jsonb)
);
COMMIT;

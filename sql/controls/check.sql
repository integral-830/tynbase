-- Hosted smoke check on a disposable branch containing the S000 orders fixture.
-- Roll back the application write and all its ledger rows. Sequence gaps are expected.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
DO $before$
DECLARE
  ledger regclass;
  row_count bigint;
BEGIN
  SELECT ledger_oid::regclass INTO STRICT ledger FROM tyn_capture.relations
    WHERE relation_oid = 'public.orders'::regclass AND usable_key;
  EXECUTE format('SELECT count(*) FROM %s', ledger) INTO row_count;
  IF row_count <> 0 OR EXISTS (SELECT FROM tyn_capture.gaps)
     OR EXISTS (SELECT FROM tyn_capture.coverage_gaps) THEN
    RAISE EXCEPTION 'start with an empty ledger and no coverage gaps';
  END IF;
  PERFORM set_config('tyn_check.markers', (SELECT count(*)::text FROM tyn_capture.markers), true);
END
$before$;

SET LOCAL ROLE tyn_agent;
DO $write$
DECLARE affected bigint;
BEGIN
  UPDATE public.orders SET status = status WHERE id = 7;
  GET DIAGNOSTICS affected = ROW_COUNT;
  IF affected <> 1 THEN
    RAISE EXCEPTION 'one application row must participate';
  END IF;
END
$write$;
RESET ROLE;

DO $check$
DECLARE
  mode text;
  ledger regclass;
  row_count bigint;
  valid_count bigint;
  image_kinds bigint;
  expected bigint;
BEGIN
  SELECT i.mode INTO STRICT mode FROM tyn_capture.installation AS i;
  SELECT ledger_oid::regclass INTO STRICT ledger FROM tyn_capture.relations
    WHERE relation_oid = 'public.orders'::regclass AND usable_key;
  EXECUTE format('SELECT count(*) FROM %s', ledger) INTO row_count;
  expected := CASE WHEN mode = 'summary' THEN 1 ELSE 2 END;
  IF mode = 'key' THEN
    EXECUTE format('SELECT count(*) FROM %s WHERE k1 = 7', ledger) INTO valid_count;
  ELSIF mode = 'append' THEN
    EXECUTE format('SELECT count(*) FROM %s WHERE (image).id = 7 AND (image).status = 0
                    AND operation = ''UPDATE'' AND image_kind IN (''old'', ''new'')', ledger)
      INTO valid_count;
    EXECUTE format('SELECT count(DISTINCT image_kind) FROM %s', ledger) INTO image_kinds;
    IF image_kinds <> 2 THEN
      RAISE EXCEPTION 'the append ledger lacks an old or new image';
    END IF;
  ELSE
    EXECUTE format('SELECT count(*) FROM %s WHERE k1 = 7 AND touched
                    AND first_present AND last_present AND (first_image).status = 0 AND (last_image).status = 0',
                   ledger) INTO valid_count;
  END IF;
  IF row_count <> expected OR valid_count <> expected
     OR EXISTS (SELECT FROM tyn_capture.gaps)
     OR EXISTS (SELECT FROM tyn_capture.coverage_gaps)
     OR (SELECT count(*) FROM tyn_capture.markers) <> current_setting('tyn_check.markers')::bigint THEN
    RAISE EXCEPTION 'one updated row did not produce exactly its expected capture';
  END IF;
END
$check$;
ROLLBACK;

DO $rolled_back$
DECLARE
  ledger regclass;
  row_count bigint;
BEGIN
  SELECT ledger_oid::regclass INTO STRICT ledger FROM tyn_capture.relations
    WHERE relation_oid = 'public.orders'::regclass AND usable_key;
  EXECUTE format('SELECT count(*) FROM %s', ledger) INTO row_count;
  IF row_count <> 0 THEN
    RAISE EXCEPTION 'rolled-back capture left ledger rows';
  END IF;
END
$rolled_back$;

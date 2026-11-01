-- Plain prevention control on one disposable, freshly loaded S000 fixture.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
DO $guard$
BEGIN
  IF current_database() !~ '^tyn_r4_[a-z0-9_]+$'
     OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname = current_user AND rolsuper)
     OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'tyn_owner' AND NOT rolcanlogin)
     OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'tyn_agent'
                    AND NOT (rolsuper OR rolcreaterole OR rolreplication OR rolbypassrls))
     OR pg_has_role('tyn_agent', 'tyn_owner', 'MEMBER') THEN
    RAISE EXCEPTION 'disposable R4 database and restricted fixture roles required';
  END IF;
  IF (SELECT count(*) FROM public.orders WHERE id IN (7,8) AND status = 0) <> 2
     OR EXISTS (SELECT FROM public.orders WHERE id = 10) THEN
    RAISE EXCEPTION 'fixture is not fresh';
  END IF;
END
$guard$;

ALTER TABLE public.orders OWNER TO tyn_owner;
REVOKE ALL ON public.orders FROM PUBLIC, tyn_agent;
GRANT USAGE ON SCHEMA public TO tyn_agent;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.orders TO tyn_agent;
REVOKE CREATE ON SCHEMA public FROM PUBLIC, tyn_agent;
CREATE SCHEMA tyn_r4_guard AUTHORIZATION tyn_owner;
REVOKE ALL ON SCHEMA tyn_r4_guard FROM PUBLIC, tyn_agent;

-- Deny the statement rather than silently filter an unauthorized target row.
CREATE FUNCTION tyn_r4_guard.permitted_key() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $rule$
BEGIN
  IF TG_OP <> 'INSERT' THEN
    IF OLD.id IS DISTINCT FROM 7::bigint THEN
      RAISE EXCEPTION 'r4_key_not_allowed' USING ERRCODE = '42501';
    END IF;
  END IF;
  IF TG_OP <> 'DELETE' THEN
    IF NEW.id IS DISTINCT FROM 7::bigint THEN
      RAISE EXCEPTION 'r4_key_not_allowed' USING ERRCODE = '42501';
    END IF;
    RETURN NEW;
  END IF;
  RETURN OLD;
END
$rule$;
ALTER FUNCTION tyn_r4_guard.permitted_key() OWNER TO tyn_owner;
REVOKE ALL ON FUNCTION tyn_r4_guard.permitted_key() FROM PUBLIC, tyn_agent;
CREATE TRIGGER tyn_r4_permitted_key BEFORE INSERT OR UPDATE OR DELETE ON public.orders
FOR EACH ROW EXECUTE FUNCTION tyn_r4_guard.permitted_key();
ALTER TABLE public.orders ENABLE ALWAYS TRIGGER tyn_r4_permitted_key;
DO $check$
BEGIN
  IF has_table_privilege('tyn_agent', 'public.orders', 'TRUNCATE, TRIGGER')
     OR has_schema_privilege('tyn_agent', 'tyn_r4_guard', 'USAGE, CREATE')
     OR has_function_privilege('tyn_agent', 'tyn_r4_guard.permitted_key()', 'EXECUTE') THEN
    RAISE EXCEPTION 'R4 role boundary failed';
  END IF;
END
$check$;
COMMIT;

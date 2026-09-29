-- Records every row that a session writes to orders. See "Audit" in docs/testing.md.
-- Install as the owner of orders: psql -X -v ON_ERROR_STOP=1 -d <database> -f audit.sql
-- Remove with audit_remove.sql. Never install it for a timed run.
-- TRUNCATE fires no row trigger. Do not grant it to a role that is audited.

BEGIN;

CREATE SCHEMA tyn_audit;

CREATE TABLE tyn_audit.counter (
    only_row boolean PRIMARY KEY DEFAULT true CHECK (only_row),
    n bigint NOT NULL
);
INSERT INTO tyn_audit.counter (n) VALUES (0);

CREATE TABLE tyn_audit.record (
    n bigint PRIMARY KEY,
    login name NOT NULL,
    op text NOT NULL CHECK (op IN ('INSERT', 'UPDATE', 'DELETE')),
    key_before bigint,
    key_after bigint
);

-- The function runs as its owner, so the writer needs no right on the tables.
-- The counter row is locked until the transaction ends. A second writer waits for it.
CREATE FUNCTION tyn_audit.write_record() RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    number bigint;
BEGIN
    UPDATE tyn_audit.counter SET n = n + 1 RETURNING n INTO STRICT number;
    -- OLD is null for an insert, NEW is null for a delete.
    INSERT INTO tyn_audit.record (n, login, op, key_before, key_after)
    VALUES (number, session_user, TG_OP, OLD.id, NEW.id);
    RETURN NULL;
END
$$;

-- Without this, any role could attach the function to its own table and forge records.
REVOKE ALL ON FUNCTION tyn_audit.write_record() FROM PUBLIC;
REVOKE ALL ON SCHEMA tyn_audit FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA tyn_audit FROM PUBLIC;

CREATE TRIGGER tyn_audit
AFTER INSERT OR UPDATE OR DELETE ON public.orders
FOR EACH ROW EXECUTE FUNCTION tyn_audit.write_record();

-- ALWAYS also fires when session_replication_role is replica.
ALTER TABLE public.orders ENABLE ALWAYS TRIGGER tyn_audit;

COMMIT;

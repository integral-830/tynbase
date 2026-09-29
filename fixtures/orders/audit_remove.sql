-- Removes audit.sql with all its records. CASCADE also drops the trigger on orders.
DROP SCHEMA tyn_audit CASCADE;

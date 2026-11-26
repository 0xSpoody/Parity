-- Run with psql as the administrator of a new dedicated Parity database.
\set ON_ERROR_STOP on
BEGIN;

DO $$
DECLARE
    role_name text;
BEGIN
    FOREACH role_name IN ARRAY ARRAY['parity_migrator', 'parity_ingest', 'parity_app'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN', role_name);
        END IF;
        IF EXISTS (
            SELECT 1 FROM pg_roles WHERE rolname = role_name
              AND (rolcanlogin OR rolsuper OR rolcreaterole OR rolcreatedb
                   OR rolreplication OR rolbypassrls)
        ) OR EXISTS (
            SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member
            WHERE r.rolname = role_name
        ) THEN
            RAISE EXCEPTION 'Unexpected attributes or memberships on Parity role %', role_name;
        END IF;
    END LOOP;
END
$$;

SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', current_database()) \gexec
SELECT format('GRANT CONNECT, CREATE ON DATABASE %I TO parity_migrator', current_database()) \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO parity_ingest, parity_app', current_database()) \gexec
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA public TO parity_migrator;

COMMIT;

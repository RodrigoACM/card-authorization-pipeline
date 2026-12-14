-- Read-only login for Tableau Desktop.
-- tableau_reader may connect to this database and read the gold schema only:
-- the Gold tables and the rpt_ views. It cannot read bronze, silver, audit, or
-- reference, and every session is read-only. The pipeline-health views in
-- gold read the audit tables with their owner's privileges, so Tableau sees
-- the pipeline status without access to audit itself.
--
-- The role is created without a password. Set it once from psql with
-- \password tableau_reader, so it never appears in Git or in shell history.
-- dbt grants SELECT on every Gold model it rebuilds (+grants in
-- dbt_project.yml), so access survives each publication.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'tableau_reader') THEN
        CREATE ROLE tableau_reader
            LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS
            CONNECTION LIMIT 5;
    END IF;
END
$$;

COMMENT ON ROLE tableau_reader IS
    'Tableau Desktop: read-only access to the gold schema of the authorization databases.';

DO $$
BEGIN
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO tableau_reader', current_database());
    EXECUTE format(
        'ALTER ROLE tableau_reader IN DATABASE %I SET default_transaction_read_only = on',
        current_database()
    );
    EXECUTE format(
        'ALTER ROLE tableau_reader IN DATABASE %I SET search_path = gold',
        current_database()
    );
    EXECUTE format(
        'ALTER ROLE tableau_reader IN DATABASE %I SET timezone = %L',
        current_database(), 'America/Sao_Paulo'
    );
    EXECUTE format(
        'ALTER ROLE tableau_reader IN DATABASE %I SET statement_timeout = %L',
        current_database(), '60s'
    );
END
$$;

GRANT USAGE ON SCHEMA gold TO tableau_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO tableau_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO tableau_reader;

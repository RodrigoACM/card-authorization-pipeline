-- Quality outcome of each loaded batch and the daily D-1 arrival check.
-- The Silver tables themselves are built by dbt; this migration only adds
-- the audit tables that Airflow writes and the schemas dbt builds into.

CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS reference;

COMMENT ON SCHEMA silver IS 'Standardized authorizations, quarantined records, and batch quality, built by dbt.';
COMMENT ON SCHEMA reference IS 'Reference data loaded by dbt seeds: response codes, card variants, and holidays.';

CREATE TABLE IF NOT EXISTS audit.batch_quality_results (
    result_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    load_id bigint NOT NULL REFERENCES audit.batch_loads (load_id),
    batch_id text NOT NULL,
    reference_date date NOT NULL,
    outcome text NOT NULL CHECK (outcome IN ('accepted', 'rejected')),
    quarantined_row_count integer NOT NULL CHECK (quarantined_row_count >= 0),
    rejection_reasons text[] NOT NULL DEFAULT '{}',
    decline_rate numeric(7, 6),
    dag_id text NOT NULL,
    dag_run_id text NOT NULL,
    code_revision text,
    checked_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((outcome = 'accepted') = (cardinality(rejection_reasons) = 0))
);

CREATE INDEX IF NOT EXISTS batch_quality_results_batch_idx
    ON audit.batch_quality_results (batch_id, checked_at DESC);

COMMENT ON TABLE audit.batch_quality_results IS
    'Quality decision for a Bronze load after the critical dbt tests. Only an accepted batch may be published.';
COMMENT ON COLUMN audit.batch_quality_results.rejection_reasons IS
    'Distinct reasons for rejection, such as manifest_mismatch or approved_zero_amount. Empty when accepted.';
COMMENT ON COLUMN audit.batch_quality_results.decline_rate IS
    'declined / (approved + declined) of the batch. Informational: a decline spike never rejects a batch.';

CREATE TABLE IF NOT EXISTS audit.arrival_checks (
    check_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reference_date date NOT NULL,
    outcome text NOT NULL CHECK (outcome IN ('complete', 'missing', 'not_loaded', 'rejected', 'incomplete')),
    batch_id text NOT NULL,
    load_id bigint REFERENCES audit.batch_loads (load_id),
    detail text NOT NULL,
    dag_id text NOT NULL,
    dag_run_id text NOT NULL,
    checked_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS arrival_checks_reference_date_idx
    ON audit.arrival_checks (reference_date, checked_at DESC);

COMMENT ON TABLE audit.arrival_checks IS
    'Daily check that the previous day (D-1) arrived, loaded, passed quality, and covers all 24 hours.';

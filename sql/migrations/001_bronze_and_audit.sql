-- Bronze authorization records and the batch load audit.
-- Apply with migrate.py, which checks the target database name first.

CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS bronze;

COMMENT ON SCHEMA audit IS 'Pipeline run metadata: one row per load attempt of a batch.';
COMMENT ON SCHEMA bronze IS 'Landed batches as typed rows, one row per record of the original JSON.';

CREATE TABLE IF NOT EXISTS audit.batch_loads (
    load_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id text NOT NULL,
    reference_date date,
    layer text NOT NULL DEFAULT 'bronze' CHECK (layer IN ('bronze')),
    status text NOT NULL CHECK (status IN ('running', 'loaded', 'failed')),
    dag_id text NOT NULL,
    dag_run_id text NOT NULL,
    code_revision text,
    expected_sha256 char(64),
    content_sha256 char(64),
    declared_row_count integer,
    declared_authorization_count bigint,
    loaded_row_count integer,
    loaded_authorization_count bigint,
    loaded_amount_cents bigint,
    error_message text,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    CHECK ((status = 'running') = (finished_at IS NULL)),
    CHECK (status <> 'loaded' OR (
        content_sha256 IS NOT NULL
        AND loaded_row_count = declared_row_count
        AND loaded_authorization_count = declared_authorization_count
    ))
);

CREATE INDEX IF NOT EXISTS batch_loads_batch_id_idx
    ON audit.batch_loads (batch_id, started_at DESC);

COMMENT ON TABLE audit.batch_loads IS
    'Every attempt to load a landed batch, including failures. A loaded row means Bronze reconciles with the manifest.';
COMMENT ON COLUMN audit.batch_loads.expected_sha256 IS 'Hash sent by the ingestion API in the DAG run configuration.';
COMMENT ON COLUMN audit.batch_loads.content_sha256 IS 'Hash of the landed file read by this load.';
COMMENT ON COLUMN audit.batch_loads.code_revision IS 'Git revision of the pipeline code that ran the load.';

CREATE TABLE IF NOT EXISTS bronze.authorization_records (
    batch_id text NOT NULL,
    record_number integer NOT NULL CHECK (record_number >= 1),
    reference_date date NOT NULL,
    hour smallint NOT NULL,
    brand text NOT NULL,
    response_code text NOT NULL,
    status text NOT NULL,
    authorization_count integer NOT NULL,
    authorized_amount_cents bigint NOT NULL,
    content_sha256 char(64) NOT NULL,
    load_id bigint NOT NULL REFERENCES audit.batch_loads (load_id),
    loaded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, record_number)
);

CREATE INDEX IF NOT EXISTS authorization_records_reference_date_idx
    ON bronze.authorization_records (reference_date);

COMMENT ON TABLE bronze.authorization_records IS
    'Records of the landed batch at the date x hour x brand x response code grain. Reloading a batch replaces its rows.';
COMMENT ON COLUMN bronze.authorization_records.record_number IS 'One-based position of the record in the landed JSON.';
COMMENT ON COLUMN bronze.authorization_records.authorized_amount_cents IS 'Aggregate authorized amount in BRL cents.';
COMMENT ON COLUMN bronze.authorization_records.load_id IS 'The audit row of the load that wrote this record.';

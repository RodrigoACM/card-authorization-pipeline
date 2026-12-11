-- Gold layer and the publication audit.
-- dbt builds the Gold fact, dimensions, and reporting views into the gold
-- schema after a batch is accepted. Airflow records each publication, with
-- the decline-rate rule applied on the batch's reference date and whether a
-- decline alert was emailed. A decline spike never blocks publication.

CREATE SCHEMA IF NOT EXISTS gold;

COMMENT ON SCHEMA gold IS
    'Published authorizations of accepted batches: fact, dimensions, and reporting views for Tableau, built by dbt.';

CREATE TABLE IF NOT EXISTS audit.batch_publications (
    publication_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    load_id bigint NOT NULL REFERENCES audit.batch_loads (load_id),
    batch_id text NOT NULL,
    reference_date date NOT NULL,
    total_volume bigint NOT NULL CHECK (total_volume >= 0),
    decline_rate numeric(7, 6),
    decline_rate_threshold numeric(5, 4) NOT NULL,
    decline_rule_version text NOT NULL,
    is_decline_alert boolean NOT NULL,
    alert_status text NOT NULL CHECK (alert_status IN ('not_needed', 'sent', 'send_failed')),
    dag_id text NOT NULL,
    dag_run_id text NOT NULL,
    code_revision text,
    published_at timestamptz NOT NULL DEFAULT now(),
    CHECK (is_decline_alert = (alert_status <> 'not_needed'))
);

CREATE INDEX IF NOT EXISTS batch_publications_batch_idx
    ON audit.batch_publications (batch_id, published_at DESC);

COMMENT ON TABLE audit.batch_publications IS
    'One row per Gold publication of a batch, with the decline-rate rule applied and the alert email status.';
COMMENT ON COLUMN audit.batch_publications.decline_rule_version IS
    'Version of the decline-rate rule in effect on the reference date, from the dbt seed alert_rules.';
COMMENT ON COLUMN audit.batch_publications.alert_status IS
    'not_needed when the decline rate is within the threshold; sent or send_failed for the "Operational anomaly published" email.';

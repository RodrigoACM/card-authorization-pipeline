-- Reconciliation of every batch from its manifest to the Tableau extract.
-- At three checkpoints of the batch DAG (after Silver, after Gold, after the
-- extract) reconciliation.py adds up rows, authorizations, and amounts in each
-- layer and compares them with the layer they came from. One row per layer
-- and checkpoint. A mismatch fails the task: after Silver it blocks the
-- publication, after Gold it fails the run before the publication is
-- audited, and in the extract it keeps the published file.

CREATE TABLE IF NOT EXISTS audit.batch_reconciliation (
    reconciliation_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    checkpoint text NOT NULL CHECK (checkpoint IN ('silver', 'gold', 'tableau_extract')),
    batch_id text NOT NULL,
    load_id bigint REFERENCES audit.batch_loads (load_id),
    reference_date date,
    stage text NOT NULL CHECK (stage IN (
        'manifest', 'bronze', 'silver_and_quarantine', 'gold', 'gold_daily', 'tableau_extract'
    )),
    compared_with text CHECK (compared_with IN (
        'manifest', 'bronze', 'silver', 'gold', 'gold_daily'
    )),
    row_count bigint,
    authorization_count bigint,
    amount_cents bigint,
    matches boolean NOT NULL,
    difference text,
    dag_id text NOT NULL,
    dag_run_id text NOT NULL,
    checked_at timestamptz NOT NULL DEFAULT now(),
    CHECK (matches = (difference IS NULL))
);

CREATE INDEX IF NOT EXISTS batch_reconciliation_batch_idx
    ON audit.batch_reconciliation (batch_id, checked_at DESC);

COMMENT ON TABLE audit.batch_reconciliation IS
    'Rows, authorizations, and amounts of a batch in each layer, compared with the layer before it.';
COMMENT ON COLUMN audit.batch_reconciliation.amount_cents IS
    'Amount in centavos (BRL): requested amount from bronze to gold_daily; authorized amount for tableau_extract, the only amount the extract carries (compared with the authorized amount of gold_daily).';
COMMENT ON COLUMN audit.batch_reconciliation.row_count IS
    'Records of the batch; days compared for tableau_extract.';

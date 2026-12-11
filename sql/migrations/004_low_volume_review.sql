-- Low-volume batches are held for a human decision instead of being published.
-- A valid batch whose volume is at most 30% of the expected volume gets the
-- quality outcome 'pending_review'. A reviewer approves or rejects it in the
-- Airflow UI, and the decision is recorded in audit.batch_reviews together with
-- a final 'accepted' or 'rejected' quality outcome.

ALTER TABLE audit.batch_quality_results
    DROP CONSTRAINT IF EXISTS batch_quality_results_outcome_check;
ALTER TABLE audit.batch_quality_results
    ADD CONSTRAINT batch_quality_results_outcome_check
    CHECK (outcome IN ('accepted', 'rejected', 'pending_review'));

ALTER TABLE audit.batch_quality_results
    ADD COLUMN IF NOT EXISTS total_volume bigint,
    ADD COLUMN IF NOT EXISTS expected_volume numeric(14, 1),
    ADD COLUMN IF NOT EXISTS volume_ratio numeric(9, 6),
    ADD COLUMN IF NOT EXISTS baseline_days smallint,
    ADD COLUMN IF NOT EXISTS comparison_group text;

COMMENT ON COLUMN audit.batch_quality_results.outcome IS
    'accepted, rejected, or pending_review (valid data with low volume, waiting for a reviewer). Only accepted may be published.';
COMMENT ON COLUMN audit.batch_quality_results.rejection_reasons IS
    'Distinct reasons the batch is not accepted, such as manifest_mismatch, low_volume, or low_volume_rejected_by_reviewer. Empty when accepted.';
COMMENT ON COLUMN audit.batch_quality_results.expected_volume IS
    'Median total volume of the previous comparable days (same comparison group). Null when there were too few to compare.';
COMMENT ON COLUMN audit.batch_quality_results.volume_ratio IS
    'total_volume / expected_volume. At or below the low-volume threshold the batch is held for review.';

ALTER TABLE audit.arrival_checks
    DROP CONSTRAINT IF EXISTS arrival_checks_outcome_check;
ALTER TABLE audit.arrival_checks
    ADD CONSTRAINT arrival_checks_outcome_check
    CHECK (outcome IN ('complete', 'missing', 'not_loaded', 'rejected', 'incomplete', 'pending_review'));

CREATE TABLE IF NOT EXISTS audit.batch_reviews (
    review_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    load_id bigint NOT NULL REFERENCES audit.batch_loads (load_id),
    batch_id text NOT NULL,
    reference_date date NOT NULL,
    review_reason text NOT NULL,
    decision text NOT NULL CHECK (decision IN ('approved', 'rejected')),
    reviewer text,
    reviewer_id text,
    comment text,
    responded_at timestamptz,
    dag_id text NOT NULL,
    dag_run_id text NOT NULL,
    code_revision text,
    recorded_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS batch_reviews_batch_idx
    ON audit.batch_reviews (batch_id, recorded_at DESC);

COMMENT ON TABLE audit.batch_reviews IS
    'Human decision on a batch held for review, such as low volume, taken in the Airflow UI.';

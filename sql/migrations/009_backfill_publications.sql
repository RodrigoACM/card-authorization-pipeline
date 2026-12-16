-- Reprocessing (backfill) of days already published.
-- A run started with backfill = true republishes an old day without emailing
-- its decline alert again: the alert stays on the report and in the audit,
-- with alert_status 'suppressed'. Regular runs are unchanged.

ALTER TABLE audit.batch_publications
    ADD COLUMN IF NOT EXISTS is_backfill boolean NOT NULL DEFAULT false;

ALTER TABLE audit.batch_publications
    DROP CONSTRAINT IF EXISTS batch_publications_alert_status_check;

ALTER TABLE audit.batch_publications
    ADD CONSTRAINT batch_publications_alert_status_check
    CHECK (alert_status IN ('not_needed', 'sent', 'send_failed', 'suppressed'));

ALTER TABLE audit.batch_publications
    DROP CONSTRAINT IF EXISTS batch_publications_suppressed_only_in_backfill;

ALTER TABLE audit.batch_publications
    ADD CONSTRAINT batch_publications_suppressed_only_in_backfill
    CHECK (alert_status <> 'suppressed' OR is_backfill);

COMMENT ON COLUMN audit.batch_publications.is_backfill IS
    'True when the run reprocessed a day on purpose (reprocess.py): its decline alert is recorded as suppressed, not emailed.';
COMMENT ON COLUMN audit.batch_publications.alert_status IS
    'not_needed when the decline rate is within the threshold; sent or send_failed for the "Operational anomaly published" email; suppressed when a backfill republished a flagged day.';

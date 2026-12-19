-- A decline alert is emailed once per content, not once per run.
-- A run that republishes bytes whose alert an earlier run already emailed
-- (for example the retry run the ingestion API starts when a batch is resent
-- after its first run failed) records the alert as 'suppressed', like a
-- backfill does. Suppression is therefore no longer limited to backfills.

ALTER TABLE audit.batch_publications
    DROP CONSTRAINT IF EXISTS batch_publications_suppressed_only_in_backfill;

COMMENT ON COLUMN audit.batch_publications.alert_status IS
    'not_needed when the decline rate is within the threshold; sent or send_failed for the "Operational anomaly published" email; suppressed when a backfill republished a flagged day, or when an earlier run already emailed the alert for the same bytes.';

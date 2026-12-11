-- Contract v2: card variant, requested amounts for every status, and the
-- largest single request in each group. Rows loaded from v1 files keep
-- format_version 1 and have no variant; reloading a batch from a v2 file
-- replaces them.

ALTER TABLE bronze.authorization_records
    ADD COLUMN IF NOT EXISTS format_version smallint NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS card_variant text,
    ADD COLUMN IF NOT EXISTS max_requested_amount_cents bigint;

ALTER TABLE bronze.authorization_records ALTER COLUMN format_version DROP DEFAULT;

ALTER TABLE bronze.authorization_records
    RENAME COLUMN authorized_amount_cents TO requested_amount_cents;

ALTER TABLE bronze.authorization_records
    ADD CONSTRAINT authorization_records_v2_columns CHECK (
        format_version = 1
        OR (card_variant IS NOT NULL AND max_requested_amount_cents IS NOT NULL)
    );

COMMENT ON COLUMN bronze.authorization_records.format_version IS 'Contract version of the landed file.';
COMMENT ON COLUMN bronze.authorization_records.card_variant IS
    'International, Gold, Platinum, or Black/Infinite. Null for rows from v1 files.';
COMMENT ON COLUMN bronze.authorization_records.requested_amount_cents IS
    'Total requested amount in BRL cents for every status. The authorized amount is this column for approved rows. Rows from v1 files hold the authorized amount, zero when not approved.';
COMMENT ON COLUMN bronze.authorization_records.max_requested_amount_cents IS
    'Largest single request in the group, in BRL cents. Null for rows from v1 files.';

ALTER TABLE audit.batch_loads
    RENAME COLUMN loaded_amount_cents TO loaded_requested_amount_cents;

COMMENT ON COLUMN audit.batch_loads.loaded_requested_amount_cents IS
    'Requested amount counted in Bronze after the insert. Loads of v1 files counted the authorized amount.';

-- +goose Up

-- Each processed DSN is now idempotent within a delivery attempt.
-- Attempt 0 represents legacy recipient-only VERP tokens.
ALTER TABLE processed_dsn_reports
    ADD COLUMN attempt_number INTEGER NOT NULL DEFAULT 0;

ALTER TABLE processed_dsn_reports
    DROP CONSTRAINT processed_dsn_report_recipient_hash_unique;

ALTER TABLE processed_dsn_reports
    ADD CONSTRAINT processed_dsn_report_attempt_number_nonnegative
    CHECK (attempt_number >= 0);

ALTER TABLE processed_dsn_reports
    ADD CONSTRAINT processed_dsn_report_recipient_attempt_hash_unique
    UNIQUE (recipient_id, attempt_number, report_sha256);

-- Retain the attempt associated with an operator decision.
-- Existing records are backfilled from the most recent delivery attempt
-- preceding the reconciliation timestamp. NULL means attribution could
-- not be established; application logic must treat it conservatively.
ALTER TABLE delivery_reconciliations
    ADD COLUMN attempt_number INTEGER;

UPDATE delivery_reconciliations dr
SET attempt_number = (
    SELECT da.attempt_number
    FROM delivery_attempts da
    WHERE da.recipient_id = dr.recipient_id
      AND da.attempted_at <= dr.created_at
    ORDER BY da.attempted_at DESC, da.attempt_number DESC
    LIMIT 1
);

ALTER TABLE delivery_reconciliations
    ADD CONSTRAINT delivery_reconciliation_attempt_number_positive
    CHECK (attempt_number IS NULL OR attempt_number > 0);

CREATE INDEX idx_delivery_reconciliations_recipient_attempt
    ON delivery_reconciliations(recipient_id, attempt_number, created_at DESC);

-- +goose Down

-- The previous uniqueness constraint cannot represent the same report
-- being processed for multiple attempts of the same recipient.
-- Fail before modifying the schema if such records exist.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM processed_dsn_reports
        GROUP BY recipient_id, report_sha256
        HAVING COUNT(*) > 1
    ) THEN
        RAISE EXCEPTION
            'cannot roll back migration 00016: duplicate DSN reports exist across delivery attempts';
    END IF;
END
$$;
-- +goose StatementEnd

DROP INDEX IF EXISTS idx_delivery_reconciliations_recipient_attempt;

ALTER TABLE delivery_reconciliations
    DROP CONSTRAINT IF EXISTS delivery_reconciliation_attempt_number_positive;

ALTER TABLE delivery_reconciliations
    DROP COLUMN IF EXISTS attempt_number;

ALTER TABLE processed_dsn_reports
    DROP CONSTRAINT IF EXISTS processed_dsn_report_recipient_attempt_hash_unique;

ALTER TABLE processed_dsn_reports
    DROP CONSTRAINT IF EXISTS processed_dsn_report_attempt_number_nonnegative;

ALTER TABLE processed_dsn_reports
    DROP COLUMN IF EXISTS attempt_number;

ALTER TABLE processed_dsn_reports
    ADD CONSTRAINT processed_dsn_report_recipient_hash_unique
    UNIQUE (recipient_id, report_sha256);
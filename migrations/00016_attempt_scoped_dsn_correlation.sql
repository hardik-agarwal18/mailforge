-- +goose Up

-- Preserve the original RFC Message-ID and delivery attempt represented by
-- each DSN. Legacy recipient-scoped VERP records leave attempt_number NULL;
-- new attempt-scoped VERP reports record the exact attempt.
ALTER TABLE processed_dsn_reports
    ADD COLUMN original_message_id TEXT,
    ADD COLUMN attempt_number INTEGER,
    ADD COLUMN stale BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE processed_dsn_reports
    ADD CONSTRAINT valid_processed_dsn_attempt_number
    CHECK (attempt_number IS NULL OR attempt_number > 0);

CREATE INDEX idx_processed_dsn_reports_recipient_attempt
    ON processed_dsn_reports(recipient_id, attempt_number, received_at DESC);

-- +goose Down

DROP INDEX IF EXISTS idx_processed_dsn_reports_recipient_attempt;
ALTER TABLE processed_dsn_reports
    DROP CONSTRAINT IF EXISTS valid_processed_dsn_attempt_number,
    DROP COLUMN IF EXISTS stale,
    DROP COLUMN IF EXISTS attempt_number,
    DROP COLUMN IF EXISTS original_message_id;

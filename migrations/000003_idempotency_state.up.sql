-- Idempotency-Key state machine (W3-01): IN_PROGRESS / COMPLETED lifecycle, ownership token,
-- raw (byte-exact) response replay and captured response headers.

ALTER TABLE idempotency_keys
    ADD COLUMN status           TEXT        NOT NULL DEFAULT 'COMPLETED',
    ADD COLUMN lock_token       UUID        NOT NULL DEFAULT gen_random_uuid(),
    ADD COLUMN locked_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN response_headers JSONB       NOT NULL DEFAULT '{}'::jsonb,
    ALTER COLUMN response_code DROP NOT NULL,
    ALTER COLUMN response_body DROP NOT NULL,
    ALTER COLUMN response_body TYPE BYTEA USING convert_to(response_body::text, 'UTF8');

ALTER TABLE idempotency_keys
    ADD CONSTRAINT chk_idempotency_keys_status
        CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
    ADD CONSTRAINT chk_idempotency_keys_completed_has_response
        CHECK (status <> 'COMPLETED' OR (response_code IS NOT NULL AND response_body IS NOT NULL));

CREATE INDEX idx_idempotency_keys_created_at
    ON idempotency_keys (created_at);

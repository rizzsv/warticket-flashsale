-- Rollback of 000003. idempotency_keys is an ephemeral replay cache (24h TTL): rows that cannot be
-- represented in the 000002 JSONB schema (IN_PROGRESS rows, NULL bodies, non-UTF8 bytes, or non-JSON
-- payloads) are safely removed before converting response_body back to JSONB NOT NULL.
-- No business data (orders, reservations, users, events) is touched.

DO $$
DECLARE
    rec RECORD;
    txt TEXT;
BEGIN
    DELETE FROM idempotency_keys
    WHERE status <> 'COMPLETED'
       OR response_code IS NULL
       OR response_body IS NULL;

    FOR rec IN SELECT user_id, key, response_body FROM idempotency_keys LOOP
        BEGIN
            txt := convert_from(rec.response_body, 'UTF8');
            IF NOT pg_input_is_valid(txt, 'jsonb') THEN
                DELETE FROM idempotency_keys WHERE user_id = rec.user_id AND key = rec.key;
            END IF;
        EXCEPTION WHEN OTHERS THEN
            DELETE FROM idempotency_keys WHERE user_id = rec.user_id AND key = rec.key;
        END;
    END LOOP;
END $$;

DROP INDEX IF EXISTS idx_idempotency_keys_created_at;

ALTER TABLE idempotency_keys
    DROP CONSTRAINT IF EXISTS chk_idempotency_keys_completed_has_response,
    DROP CONSTRAINT IF EXISTS chk_idempotency_keys_status;

ALTER TABLE idempotency_keys
    ALTER COLUMN response_body TYPE JSONB USING convert_from(response_body, 'UTF8')::jsonb,
    ALTER COLUMN response_body SET NOT NULL,
    ALTER COLUMN response_code SET NOT NULL,
    DROP COLUMN response_headers,
    DROP COLUMN locked_at,
    DROP COLUMN lock_token,
    DROP COLUMN status;

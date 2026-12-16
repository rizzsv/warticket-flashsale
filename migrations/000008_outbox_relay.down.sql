DROP INDEX IF EXISTS idx_outbox_events_published_at;
ALTER TABLE outbox_events
    DROP CONSTRAINT IF EXISTS chk_outbox_events_attempts,
    DROP COLUMN IF EXISTS last_error,
    DROP COLUMN IF EXISTS attempts;

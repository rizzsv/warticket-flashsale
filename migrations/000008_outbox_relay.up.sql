-- Outbox relay (W4-03). The relay claims unpublished rows (FOR UPDATE SKIP LOCKED, index
-- idx_outbox_events_unpublished from 000002), publishes them with publisher confirms and sets published_at.
--
-- attempts   : failed publish attempts of this row (debugging; a row is retried every poll until it is sent).
-- last_error : the most recent publish error, truncated; never contains credentials.
ALTER TABLE outbox_events
    ADD COLUMN attempts   INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN last_error TEXT    NULL,
    ADD CONSTRAINT chk_outbox_events_attempts CHECK (attempts >= 0);

-- Cleanup of rows published more than OUTBOX_RETENTION (7 days) ago.
CREATE INDEX idx_outbox_events_published_at
    ON outbox_events (published_at)
    WHERE published_at IS NOT NULL;

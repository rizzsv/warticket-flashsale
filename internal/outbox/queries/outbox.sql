-- name: InsertOutboxEvent :exec
INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
VALUES (@id, @aggregate_type, @aggregate_id, @event_type, @payload);

-- name: ClaimUnpublishedEvents :many
-- Locks up to batch_limit unpublished rows, oldest first. Rows locked by another relay are skipped, so
-- parallel relays never claim the same row.
SELECT id, event_type, payload, created_at, attempts
FROM outbox_events
WHERE published_at IS NULL
ORDER BY created_at, id
LIMIT @batch_limit
FOR UPDATE SKIP LOCKED;

-- name: MarkEventsPublished :execrows
UPDATE outbox_events
SET published_at = now()
WHERE id = ANY(@ids::uuid[])
  AND published_at IS NULL;

-- name: RecordPublishFailure :exec
UPDATE outbox_events
SET attempts = attempts + 1,
    last_error = @last_error
WHERE id = @id;

-- name: OutboxBacklog :one
SELECT count(*)::bigint AS pending,
       COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8 AS oldest_age_seconds
FROM outbox_events
WHERE published_at IS NULL;

-- name: DeletePublishedBefore :execrows
DELETE FROM outbox_events
WHERE id IN (
    SELECT o.id FROM outbox_events o
    WHERE o.published_at < sqlc.arg(published_before)::timestamptz
    ORDER BY o.published_at
    LIMIT sqlc.arg(batch_limit)::int
);

-- name: InsertOutboxEvent :exec
INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
VALUES (@id, @aggregate_type, @aggregate_id, @event_type, @payload);

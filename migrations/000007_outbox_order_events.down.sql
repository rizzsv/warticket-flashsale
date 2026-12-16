ALTER TABLE outbox_events DROP CONSTRAINT IF EXISTS chk_outbox_events_payload_object;
DROP INDEX IF EXISTS uq_outbox_events_order_event;

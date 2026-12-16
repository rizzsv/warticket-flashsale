-- Transactional outbox for order events (W4-02). outbox_events exists since 000002 and was unused until now.
--
-- Every order event type happens at most once per order (the order state machine only moves forward), so
-- the database refuses a second order.created / order.paid / order.failed / order.expired row for the same
-- order. A bug that tries anyway aborts the whole transaction, including the order change itself.
CREATE UNIQUE INDEX uq_outbox_events_order_event
    ON outbox_events (aggregate_id, event_type)
    WHERE aggregate_type = 'order';

-- Payloads are versioned JSON objects ({"version": 1, ...}); see docs/events.md.
ALTER TABLE outbox_events
    ADD CONSTRAINT chk_outbox_events_payload_object CHECK (jsonb_typeof(payload) = 'object');

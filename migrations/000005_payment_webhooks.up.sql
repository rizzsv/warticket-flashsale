-- Payment webhooks (W3-04): exactly-once processing per event_id, the PAID_AFTER_EXPIRY refund state and the
-- time a payment was confirmed.

ALTER TABLE orders DROP CONSTRAINT chk_orders_status;
ALTER TABLE orders ADD CONSTRAINT chk_orders_status
    CHECK (status IN ('PENDING_PAYMENT', 'PAID', 'FAILED', 'EXPIRED', 'PAID_AFTER_EXPIRY'));

ALTER TABLE orders ADD COLUMN paid_at TIMESTAMPTZ NULL;

-- One row per gateway event. The primary key is the deduplication gate: a concurrent or repeated delivery of the
-- same event_id waits on, then conflicts with, the first insert and is answered as already processed.
-- order_id is the order named in the signed payload; it is not a foreign key because an event for an unknown
-- order is still recorded (outcome UNKNOWN_ORDER) for audit.
CREATE TABLE processed_webhooks (
    event_id     TEXT PRIMARY KEY,
    payment_ref  TEXT NOT NULL,
    order_id     UUID NOT NULL,
    event_status TEXT NOT NULL,
    outcome      TEXT NULL,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_processed_webhooks_event_status CHECK (event_status IN ('PAID', 'FAILED')),
    CONSTRAINT chk_processed_webhooks_outcome CHECK (outcome IN (
        'PAID', 'FAILED', 'PAID_AFTER_EXPIRY', 'REFUND_REQUIRED', 'IGNORED', 'MISMATCH', 'UNKNOWN_ORDER'))
);

CREATE INDEX idx_processed_webhooks_order_id ON processed_webhooks (order_id);

-- Reverts 000005. The old status constraint is restored first and fails on purpose while any order is
-- PAID_AFTER_EXPIRY: those orders need a refund decision before rollback, and silently rewriting their status
-- would lose that fact. Because it runs first, a blocked rollback changes nothing.

ALTER TABLE orders DROP CONSTRAINT chk_orders_status;
ALTER TABLE orders ADD CONSTRAINT chk_orders_status
    CHECK (status IN ('PENDING_PAYMENT', 'PAID', 'FAILED', 'EXPIRED'));

ALTER TABLE orders DROP COLUMN IF EXISTS paid_at;

DROP TABLE IF EXISTS processed_webhooks;

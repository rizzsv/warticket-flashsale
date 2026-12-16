-- Rollback of 000004: drops the payment deadline and checkout key. Orders themselves are kept.

DROP INDEX IF EXISTS idx_orders_pending_pay_before;

ALTER TABLE orders
    DROP COLUMN IF EXISTS checkout_key,
    DROP COLUMN IF EXISTS pay_before;

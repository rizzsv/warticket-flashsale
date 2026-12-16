-- Checkout (W3-02): payment deadline per order and the Idempotency-Key that created it.
--
-- pay_before   : deadline for paying a PENDING_PAYMENT order; the worker expires the order after it
--                and returns the held stock to Redis.
-- checkout_key : Idempotency-Key of the checkout request that created the order. A retry with the
--                same key may resume an order whose payment intent could not be created; a different
--                key is always rejected with 409 (one order per reservation).

ALTER TABLE orders
    ADD COLUMN pay_before   TIMESTAMPTZ NULL,
    ADD COLUMN checkout_key TEXT        NULL;

-- Backfill rows created before this migration (none are created by the application before W3-02).
UPDATE orders
SET pay_before = created_at + interval '15 minutes'
WHERE pay_before IS NULL;

ALTER TABLE orders
    ALTER COLUMN pay_before SET NOT NULL;

-- Order expiry sweeper: WHERE status = 'PENDING_PAYMENT' AND pay_before < $now ORDER BY pay_before.
CREATE INDEX idx_orders_pending_pay_before
    ON orders (pay_before)
    WHERE status = 'PENDING_PAYMENT';

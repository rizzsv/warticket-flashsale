-- name: CreateOrder :one
INSERT INTO orders (id, user_id, reservation_id, total_idr, status, pay_before, checkout_key)
VALUES ($1, $2, $3, $4, 'PENDING_PAYMENT', $5, $6)
RETURNING id, user_id, reservation_id, total_idr, status, payment_ref, version, created_at, updated_at, pay_before, checkout_key, paid_at, confirmed_at;

-- name: CreateOrderItem :one
INSERT INTO order_items (id, order_id, category_id, qty, unit_price_idr)
VALUES ($1, $2, $3, $4, $5)
RETURNING id, order_id, category_id, qty, unit_price_idr;

-- name: GetOrderByID :one
SELECT id, user_id, reservation_id, total_idr, status, payment_ref, version, created_at, updated_at, pay_before, checkout_key, paid_at, confirmed_at
FROM orders
WHERE id = $1;

-- name: GetOrderByReservationID :one
SELECT id, user_id, reservation_id, total_idr, status, payment_ref, version, created_at, updated_at, pay_before, checkout_key, paid_at, confirmed_at
FROM orders
WHERE reservation_id = $1;

-- name: SetOrderPaymentRef :one
-- Stores the gateway reference once; a retry with the same reference is a no-op update.
UPDATE orders
SET payment_ref = sqlc.arg(payment_ref),
    updated_at  = now()
WHERE id = sqlc.arg(id)
  AND status = 'PENDING_PAYMENT'
  AND (payment_ref IS NULL OR payment_ref = sqlc.arg(payment_ref))
RETURNING id, user_id, reservation_id, total_idr, status, payment_ref, version, created_at, updated_at, pay_before, checkout_key, paid_at, confirmed_at;

-- name: LockReservationForCheckout :one
-- Filtering by user_id inside the locking query means another user's reservation is
-- indistinguishable from a missing one (no existence leak, no lock taken on it).
SELECT id, user_id, event_id, category_id, qty, status, expires_at
FROM reservations
WHERE id = sqlc.arg(id)
  AND user_id = sqlc.arg(user_id)
FOR UPDATE;

-- name: MarkReservationConverted :execrows
UPDATE reservations
SET status = 'CONVERTED',
    updated_at = now()
WHERE id = $1
  AND status = 'HELD';

-- name: GetCategoryPricing :one
SELECT id, price_idr, quota
FROM ticket_categories
WHERE id = $1;

-- name: ListExpiredPendingOrdersForUpdate :many
SELECT o.id, o.reservation_id, r.category_id, r.qty, tc.quota
FROM orders o
JOIN reservations r ON r.id = o.reservation_id
JOIN ticket_categories tc ON tc.id = r.category_id
WHERE o.status = 'PENDING_PAYMENT'
  AND o.pay_before < sqlc.arg(now)
ORDER BY o.pay_before ASC
LIMIT sqlc.arg(batch_limit)
FOR UPDATE OF o SKIP LOCKED;

-- name: MarkOrderExpired :execrows
UPDATE orders
SET status = 'EXPIRED',
    version = version + 1,
    updated_at = now()
WHERE id = $1
  AND status = 'PENDING_PAYMENT';

-- name: InsertProcessedWebhook :execrows
-- The deduplication gate (W3-04 step 2): 0 rows means this event_id was already processed (or is being
-- processed by a transaction that will commit first).
INSERT INTO processed_webhooks (event_id, payment_ref, order_id, event_status)
VALUES ($1, $2, $3, $4)
ON CONFLICT (event_id) DO NOTHING;

-- name: SetProcessedWebhookOutcome :execrows
UPDATE processed_webhooks
SET outcome = sqlc.arg(outcome)
WHERE event_id = sqlc.arg(event_id);

-- name: LockOrderForPaymentByRef :one
SELECT o.id, o.reservation_id, o.total_idr, o.status, o.payment_ref, r.category_id, r.qty, tc.quota
FROM orders o
JOIN reservations r ON r.id = o.reservation_id
JOIN ticket_categories tc ON tc.id = r.category_id
WHERE o.payment_ref = $1
FOR UPDATE OF o;

-- name: LockOrderForPaymentByID :one
SELECT o.id, o.reservation_id, o.total_idr, o.status, o.payment_ref, r.category_id, r.qty, tc.quota
FROM orders o
JOIN reservations r ON r.id = o.reservation_id
JOIN ticket_categories tc ON tc.id = r.category_id
WHERE o.id = $1
FOR UPDATE OF o;

-- name: TransitionOrderForPayment :execrows
-- Moves a locked order from one status to another and records the gateway reference (attached here when the
-- webhook beat checkout to it) and the payment time.
UPDATE orders
SET status      = sqlc.arg(to_status),
    payment_ref = sqlc.arg(payment_ref),
    paid_at     = sqlc.narg(paid_at),
    version     = version + 1,
    updated_at  = now()
WHERE id = sqlc.arg(id)
  AND status = sqlc.arg(from_status);

-- name: AttachPaymentRef :execrows
UPDATE orders
SET payment_ref = sqlc.arg(payment_ref),
    updated_at  = now()
WHERE id = sqlc.arg(id)
  AND payment_ref IS NULL;

-- name: IncrementSoldWithinQuota :execrows
-- W3-04 step 5. The explicit quota predicate turns "would oversell" into 0 rows instead of an aborted
-- transaction; chk_ticket_categories_sold_bounds stays the last line of defence.
UPDATE ticket_categories
SET sold       = sold + sqlc.arg(qty),
    updated_at = now()
WHERE id = sqlc.arg(id)
  AND sold + sqlc.arg(qty) <= quota;

-- name: GetOrderEventHeader :one
-- Order fields and the buyer's email for outbox event payloads (W4-02); read on the same transaction that
-- changed the order, so it sees that change.
SELECT o.id, o.user_id, u.email AS user_email, o.reservation_id, o.status, o.total_idr, o.payment_ref,
       o.pay_before, o.paid_at
FROM orders o
JOIN users u ON u.id = o.user_id
WHERE o.id = $1;

-- name: ListOrderEventItems :many
SELECT oi.category_id, c.name AS category_name, c.event_id, e.name AS event_name, oi.qty, oi.unit_price_idr
FROM order_items oi
JOIN ticket_categories c ON c.id = oi.category_id
JOIN events e ON e.id = c.event_id
WHERE oi.order_id = $1
ORDER BY oi.id;

-- name: CreateOrder :one
INSERT INTO orders (id, user_id, reservation_id, total_idr, status, pay_before, checkout_key)
VALUES ($1, $2, $3, $4, 'PENDING_PAYMENT', $5, $6)
RETURNING id, user_id, reservation_id, total_idr, status, payment_ref, version, created_at, updated_at, pay_before, checkout_key;

-- name: CreateOrderItem :one
INSERT INTO order_items (id, order_id, category_id, qty, unit_price_idr)
VALUES ($1, $2, $3, $4, $5)
RETURNING id, order_id, category_id, qty, unit_price_idr;

-- name: GetOrderByID :one
SELECT id, user_id, reservation_id, total_idr, status, payment_ref, version, created_at, updated_at, pay_before, checkout_key
FROM orders
WHERE id = $1;

-- name: GetOrderByReservationID :one
SELECT id, user_id, reservation_id, total_idr, status, payment_ref, version, created_at, updated_at, pay_before, checkout_key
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
RETURNING id, user_id, reservation_id, total_idr, status, payment_ref, version, created_at, updated_at, pay_before, checkout_key;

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

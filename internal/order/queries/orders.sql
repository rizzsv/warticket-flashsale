-- name: CreateOrder :one
INSERT INTO orders (id, user_id, reservation_id, total_idr, status)
VALUES ($1, $2, $3, $4, 'PENDING_PAYMENT')
RETURNING id, user_id, reservation_id, total_idr, status, payment_ref, version, created_at, updated_at;

-- name: CreateOrderItem :one
INSERT INTO order_items (id, order_id, category_id, qty, unit_price_idr)
VALUES ($1, $2, $3, $4, $5)
RETURNING id, order_id, category_id, qty, unit_price_idr;

-- name: GetOrderByID :one
SELECT id, user_id, reservation_id, total_idr, status, payment_ref, version, created_at, updated_at
FROM orders
WHERE id = $1;

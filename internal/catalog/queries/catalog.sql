-- name: ListActiveEventsFirstPage :many
SELECT id, name, venue, starts_at, sale_starts_at, sale_ends_at, status, created_at, updated_at
FROM events
WHERE status = 'PUBLISHED'
  AND sale_ends_at > now()
ORDER BY sale_starts_at ASC, id ASC
LIMIT $1;

-- name: ListActiveEventsAfterCursor :many
SELECT id, name, venue, starts_at, sale_starts_at, sale_ends_at, status, created_at, updated_at
FROM events
WHERE status = 'PUBLISHED'
  AND sale_ends_at > now()
  AND (sale_starts_at > sqlc.arg(cursor_sale_starts_at)::timestamptz
       OR (sale_starts_at = sqlc.arg(cursor_sale_starts_at)::timestamptz AND id > sqlc.arg(cursor_id)::uuid))
ORDER BY sale_starts_at ASC, id ASC
LIMIT sqlc.arg(page_limit);

-- name: GetEventByID :one
SELECT id, name, venue, starts_at, sale_starts_at, sale_ends_at, status, created_at, updated_at
FROM events
WHERE id = $1;

-- name: ListCategoriesByEventID :many
SELECT id, event_id, name, price_idr, quota, sold, created_at, updated_at
FROM ticket_categories
WHERE event_id = $1
ORDER BY price_idr ASC, id ASC;

-- name: ListAllPublishedCategories :many
SELECT tc.id, tc.event_id, tc.name, tc.price_idr, tc.quota, tc.sold, tc.created_at, tc.updated_at
FROM ticket_categories tc
JOIN events e ON e.id = tc.event_id
WHERE e.status = 'PUBLISHED'
  AND e.sale_ends_at > now()
ORDER BY tc.event_id ASC, tc.id ASC;

-- name: GetCategoryByID :one
SELECT id, event_id, name, price_idr, quota, sold, created_at, updated_at
FROM ticket_categories
WHERE id = $1;

-- name: GetCategoryForUpdate :one
SELECT id, event_id, name, price_idr, quota, sold, created_at, updated_at
FROM ticket_categories
WHERE id = $1
FOR UPDATE;

-- name: CreateEvent :one
INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status)
VALUES ($1, $2, $3, $4, $5, $6, $7)
RETURNING id, name, venue, starts_at, sale_starts_at, sale_ends_at, status, created_at, updated_at;

-- name: CreateTicketCategory :one
INSERT INTO ticket_categories (id, event_id, name, price_idr, quota)
VALUES ($1, $2, $3, $4, $5)
RETURNING id, event_id, name, price_idr, quota, sold, created_at, updated_at;

-- name: IncrementSold :one
UPDATE ticket_categories
SET sold = sold + $2,
    updated_at = now()
WHERE id = $1
  AND sold + $2 <= quota
RETURNING id, event_id, name, price_idr, quota, sold, created_at, updated_at;

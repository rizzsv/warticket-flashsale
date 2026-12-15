-- name: CreateReservation :one
INSERT INTO reservations (id, user_id, event_id, category_id, qty, status, expires_at)
VALUES ($1, $2, $3, $4, $5, 'HELD', $6)
RETURNING id, user_id, event_id, category_id, qty, status, expires_at, released_at, created_at, updated_at;

-- name: GetReservationByID :one
SELECT id, user_id, event_id, category_id, qty, status, expires_at, released_at, created_at, updated_at
FROM reservations
WHERE id = $1;

-- name: GetActiveReservationByUserAndEvent :one
SELECT id, user_id, event_id, category_id, qty, status, expires_at, released_at, created_at, updated_at
FROM reservations
WHERE user_id = $1
  AND event_id = $2
  AND status = 'HELD'
  AND expires_at > now();

-- name: ReleaseReservationByIDAndUser :one
UPDATE reservations
SET status = 'RELEASED',
    released_at = now(),
    updated_at = now()
WHERE id = $1
  AND user_id = $2
  AND status = 'HELD'
RETURNING id, user_id, event_id, category_id, qty, status, expires_at, released_at, created_at, updated_at;

-- name: ListExpiredReservationsForUpdate :many
SELECT id, user_id, event_id, category_id, qty, status, expires_at, released_at, created_at, updated_at
FROM reservations
WHERE status = 'HELD'
  AND expires_at < $1
ORDER BY expires_at ASC
LIMIT $2
FOR UPDATE SKIP LOCKED;

-- name: MarkReservationExpired :one
UPDATE reservations
SET status = 'EXPIRED',
    released_at = now(),
    updated_at = now()
WHERE id = $1
  AND status = 'HELD'
RETURNING id, user_id, event_id, category_id, qty, status, expires_at, released_at, created_at, updated_at;

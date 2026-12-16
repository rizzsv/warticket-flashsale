-- name: ComputeExpectedStock :one
-- One statement, so quota, sold and the in-flight sums come from the same snapshot: checkout (HELD →
-- PENDING_PAYMENT) and payment (PENDING_PAYMENT → PAID with sold += qty) are atomic, so no unit is counted twice
-- or missed. Every HELD reservation counts, also one past expires_at: its units stay in Redis until the sweeper
-- releases them (conflict C7).
SELECT tc.quota,
       tc.sold,
       (SELECT COALESCE(SUM(r.qty), 0)::INTEGER
          FROM reservations r
         WHERE r.category_id = tc.id
           AND r.status = 'HELD') AS held,
       (SELECT COALESCE(SUM(r.qty), 0)::INTEGER
          FROM orders o
          JOIN reservations r ON r.id = o.reservation_id
         WHERE r.category_id = tc.id
           AND o.status = 'PENDING_PAYMENT') AS pending_payment
FROM ticket_categories tc
WHERE tc.id = $1;

-- name: ListReconcilableCategoryIDs :many
-- Categories that can still be reserved: the same set the API warms up at startup.
SELECT tc.id
FROM ticket_categories tc
JOIN events e ON e.id = tc.event_id
WHERE e.status = 'PUBLISHED'
  AND e.sale_ends_at > now()
ORDER BY tc.id;

-- name: TryLockCategoryReconcile :one
-- Serialises reconciliation of one category across API and worker instances for the current transaction, so two
-- fixes can never apply the same correction twice.
SELECT pg_try_advisory_xact_lock(hashtextextended('reconcile:' || sqlc.arg(category_id)::text, 0)) AS locked;

-- name: InsertStockDiscrepancy :exec
INSERT INTO stock_discrepancies (id, category_id, expected, actual, applied, quota, sold, held, pending_payment, action, source)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11);

-- name: CategoryActivity :one
-- Whether any reservation or order of the category changed within the last window_seconds (database clock).
-- Every reservation and order state change sets updated_at in the same commit, including the releases that
-- return stock to Redis only after commit, so "no activity" means none of them is between its commit and its
-- Redis step.
SELECT tc.event_id,
       (EXISTS (SELECT 1
                  FROM reservations r
                 WHERE r.category_id = tc.id
                   AND r.updated_at > now() - make_interval(secs => sqlc.arg(window_seconds)::DOUBLE PRECISION))
        OR EXISTS (SELECT 1
                     FROM orders o
                     JOIN reservations r ON r.id = o.reservation_id
                    WHERE r.category_id = tc.id
                      AND o.updated_at > now() - make_interval(secs => sqlc.arg(window_seconds)::DOUBLE PRECISION))
       )::BOOLEAN AS recently_active
FROM ticket_categories tc
WHERE tc.id = sqlc.arg(category_id);

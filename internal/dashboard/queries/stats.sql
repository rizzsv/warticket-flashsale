-- W5-03 (RIZ-36): admin dashboard reads. Every query is bounded by one event's categories and uses an index:
-- idx_ticket_categories_event_id, idx_reservations_category_id, orders.reservation_id (unique),
-- pk_sales_summary and idx_stock_discrepancies_category_detected.

-- name: GetEvent :one
SELECT id, name, status, sale_starts_at, sale_ends_at
FROM events
WHERE id = @id;

-- name: ListCategoryStats :many
SELECT c.id, c.name, c.quota, c.sold,
       COALESCE(h.held_reservations, 0)::bigint AS held_reservations,
       COALESCE(h.held_qty, 0)::bigint          AS held_qty,
       COALESCE(s.tickets_sold, 0)::bigint      AS summary_tickets_sold,
       COALESCE(s.revenue_idr, 0)::bigint       AS summary_revenue_idr
FROM ticket_categories c
LEFT JOIN LATERAL (
    SELECT count(*) AS held_reservations, sum(r.qty) AS held_qty
    FROM reservations r
    WHERE r.category_id = c.id AND r.status = 'HELD'
) h ON true
LEFT JOIN sales_summary s ON s.event_id = c.event_id AND s.category_id = c.id
WHERE c.event_id = @event_id
ORDER BY c.created_at, c.id;

-- name: CountOrdersByStatus :many
SELECT o.status, count(*)::bigint AS orders
FROM reservations r
JOIN orders o ON o.reservation_id = r.id
WHERE r.category_id = ANY(@category_ids::uuid[])
GROUP BY o.status
ORDER BY o.status;

-- name: LatestDiscrepancy :many
SELECT d.category_id, d.expected, d.actual, d.applied, d.action, d.source, d.detected_at
FROM stock_discrepancies d
WHERE d.category_id = ANY(@category_ids::uuid[])
ORDER BY d.detected_at DESC
LIMIT 1;

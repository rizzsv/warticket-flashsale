-- name: MarkMessageProcessed :execrows
INSERT INTO processed_messages (consumer, message_id)
VALUES (@consumer, @message_id)
ON CONFLICT (consumer, message_id) DO NOTHING;

-- name: AddSale :exec
INSERT INTO sales_summary (event_id, category_id, tickets_sold, revenue_idr, orders_count)
VALUES (@event_id, @category_id, @tickets_sold, @revenue_idr, @orders_count)
ON CONFLICT (event_id, category_id) DO UPDATE
SET tickets_sold = sales_summary.tickets_sold + EXCLUDED.tickets_sold,
    revenue_idr  = sales_summary.revenue_idr + EXCLUDED.revenue_idr,
    orders_count = sales_summary.orders_count + EXCLUDED.orders_count,
    updated_at   = now();

-- name: GetEventName :one
SELECT name FROM events WHERE id = @id;

-- name: ListEventSummary :many
SELECT c.id AS category_id, c.name AS category_name,
       COALESCE(s.tickets_sold, 0)::bigint AS tickets_sold,
       COALESCE(s.revenue_idr, 0)::bigint AS revenue_idr,
       COALESCE(s.orders_count, 0)::bigint AS orders_count,
       s.updated_at AS updated_at
FROM ticket_categories c
LEFT JOIN sales_summary s ON s.event_id = c.event_id AND s.category_id = c.id
WHERE c.event_id = @event_id
ORDER BY c.created_at, c.id;

-- name: CompareSummaryWithOrders :many
-- Every (event, category) where the read model and a direct count over PAID orders exist, side by side.
WITH direct AS (
    SELECT c.event_id, oi.category_id,
           sum(oi.qty)::bigint                          AS tickets_sold,
           sum(oi.qty::bigint * oi.unit_price_idr)::bigint AS revenue_idr,
           count(DISTINCT o.id)::bigint                 AS orders_count
    FROM orders o
    JOIN order_items oi ON oi.order_id = o.id
    JOIN ticket_categories c ON c.id = oi.category_id
    WHERE o.status = 'PAID'
    GROUP BY c.event_id, oi.category_id
)
SELECT COALESCE(d.event_id, s.event_id)::uuid       AS event_id,
       COALESCE(d.category_id, s.category_id)::uuid AS category_id,
       COALESCE(d.tickets_sold, 0)::bigint AS direct_tickets_sold,
       COALESCE(s.tickets_sold, 0)::bigint AS summary_tickets_sold,
       COALESCE(d.revenue_idr, 0)::bigint  AS direct_revenue_idr,
       COALESCE(s.revenue_idr, 0)::bigint  AS summary_revenue_idr,
       COALESCE(d.orders_count, 0)::bigint AS direct_orders_count,
       COALESCE(s.orders_count, 0)::bigint AS summary_orders_count
FROM direct d
FULL OUTER JOIN sales_summary s ON s.event_id = d.event_id AND s.category_id = d.category_id
ORDER BY 1, 2;

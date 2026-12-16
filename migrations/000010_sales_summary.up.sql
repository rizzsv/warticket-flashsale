-- W4-05 (RIZ-31): sales read model per event and category, maintained by the order.paid.report consumer.
CREATE TABLE sales_summary (
    event_id     UUID        NOT NULL REFERENCES events (id),
    category_id  UUID        NOT NULL REFERENCES ticket_categories (id),
    tickets_sold BIGINT      NOT NULL DEFAULT 0,
    revenue_idr  BIGINT      NOT NULL DEFAULT 0,
    orders_count BIGINT      NOT NULL DEFAULT 0,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pk_sales_summary PRIMARY KEY (event_id, category_id),
    CONSTRAINT chk_sales_summary_non_negative CHECK (tickets_sold >= 0 AND revenue_idr >= 0 AND orders_count >= 0)
);

-- Backfill PAID orders that will never produce an order.paid event: those paid before the outbox (W4-02)
-- have no order.paid row. Orders that have one are counted by the consumer when the event arrives, so they are
-- left out here and nothing is counted twice.
INSERT INTO sales_summary (event_id, category_id, tickets_sold, revenue_idr, orders_count)
SELECT c.event_id, oi.category_id, sum(oi.qty), sum(oi.qty::bigint * oi.unit_price_idr), count(DISTINCT o.id)
FROM orders o
JOIN order_items oi ON oi.order_id = o.id
JOIN ticket_categories c ON c.id = oi.category_id
WHERE o.status = 'PAID'
  AND NOT EXISTS (
      SELECT 1 FROM outbox_events e
      WHERE e.aggregate_type = 'order' AND e.aggregate_id = o.id AND e.event_type = 'order.paid'
  )
GROUP BY c.event_id, oi.category_id;

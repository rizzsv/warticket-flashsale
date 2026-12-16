-- name: MarkMessageProcessed :execrows
INSERT INTO processed_messages (consumer, message_id)
VALUES (@consumer, @message_id)
ON CONFLICT (consumer, message_id) DO NOTHING;

-- name: GetOrderForTickets :one
SELECT id, user_id, status, confirmed_at
FROM orders
WHERE id = @id;

-- name: InsertTicket :execrows
INSERT INTO tickets (id, order_id, seq, event_id, category_id, code, qr_png)
VALUES (@id, @order_id, @seq, @event_id, @category_id, @code, @qr_png)
ON CONFLICT (order_id, seq) DO NOTHING;

-- name: InsertTicketEmail :exec
INSERT INTO ticket_emails (order_id, recipient)
VALUES (@order_id, @recipient)
ON CONFLICT (order_id) DO NOTHING;

-- name: ClaimTicketEmail :one
UPDATE ticket_emails
SET claimed_until = now() + make_interval(secs => sqlc.arg(lease_seconds)::float8),
    attempts      = attempts + 1
WHERE order_id = @order_id
  AND email_sent_at IS NULL
  AND (claimed_until IS NULL OR claimed_until < now())
RETURNING recipient, attempts;

-- name: MarkTicketEmailSent :exec
UPDATE ticket_emails
SET email_sent_at = now(), claimed_until = NULL, last_error = NULL
WHERE order_id = @order_id;

-- name: ReleaseTicketEmail :exec
UPDATE ticket_emails
SET claimed_until = NULL, last_error = @last_error
WHERE order_id = @order_id AND email_sent_at IS NULL;

-- name: GetTicketEmail :one
SELECT order_id, recipient, email_sent_at, attempts, last_error
FROM ticket_emails
WHERE order_id = @order_id;

-- name: ListOrderTickets :many
SELECT t.id, t.seq, t.code, t.qr_png, t.issued_at,
       t.event_id, e.name AS event_name, t.category_id, c.name AS category_name
FROM tickets t
JOIN events e ON e.id = t.event_id
JOIN ticket_categories c ON c.id = t.category_id
WHERE t.order_id = @order_id
ORDER BY t.seq;

-- name: ConfirmPaidOrder :execrows
UPDATE orders
SET confirmed_at = now(), updated_at = now()
WHERE id = @id AND status = 'PAID' AND confirmed_at IS NULL;

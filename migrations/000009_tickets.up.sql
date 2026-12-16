-- W4-04 (RIZ-30): e-tickets issued by the order.paid consumers.

-- Idempotent receiver: one row per (consumer, message) that changed state. A redelivered or duplicated message
-- finds its row and changes nothing.
CREATE TABLE processed_messages (
    consumer     TEXT        NOT NULL,
    message_id   TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pk_processed_messages PRIMARY KEY (consumer, message_id),
    CONSTRAINT chk_processed_messages_consumer CHECK (length(consumer) BETWEEN 1 AND 100),
    CONSTRAINT chk_processed_messages_message_id CHECK (length(message_id) BETWEEN 1 AND 200)
);

-- One row per admitted seat. seq numbers an order's tickets 1..total qty, so the same order can never be
-- ticketed twice even by two different messages. code is globally unique (crypto/rand, base32).
CREATE TABLE tickets (
    id          UUID        PRIMARY KEY,
    order_id    UUID        NOT NULL REFERENCES orders (id),
    seq         INT         NOT NULL,
    event_id    UUID        NOT NULL REFERENCES events (id),
    category_id UUID        NOT NULL REFERENCES ticket_categories (id),
    code        TEXT        NOT NULL,
    qr_png      BYTEA       NOT NULL,
    issued_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_tickets_code UNIQUE (code),
    CONSTRAINT uq_tickets_order_seq UNIQUE (order_id, seq),
    CONSTRAINT chk_tickets_seq_positive CHECK (seq >= 1),
    CONSTRAINT chk_tickets_code_format CHECK (code ~ '^[A-Z2-7]{16}$'),
    CONSTRAINT chk_tickets_qr_png_not_empty CHECK (octet_length(qr_png) > 0)
);

-- The ticket email of an order, sent after the tickets commit. claimed_until is a short lease so that only one
-- consumer sends at a time; email_sent_at marks it sent. A failed send clears the lease and records the error.
CREATE TABLE ticket_emails (
    order_id      UUID        PRIMARY KEY REFERENCES orders (id),
    recipient     TEXT        NOT NULL,
    email_sent_at TIMESTAMPTZ NULL,
    attempts      INT         NOT NULL DEFAULT 0,
    last_error    TEXT        NULL,
    claimed_until TIMESTAMPTZ NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_ticket_emails_attempts CHECK (attempts >= 0),
    CONSTRAINT chk_ticket_emails_recipient CHECK (length(recipient) BETWEEN 3 AND 320)
);

-- Decision C1: confirmation is a timestamp, not a new order status.
ALTER TABLE orders ADD COLUMN confirmed_at TIMESTAMPTZ NULL;

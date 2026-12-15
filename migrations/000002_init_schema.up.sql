-- Core domain schema for War Tiket & Flash Sale (W1-01).

CREATE TABLE users (
    id            UUID PRIMARY KEY,
    email         TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role          TEXT NOT NULL DEFAULT 'user',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_users_role CHECK (role IN ('user', 'admin'))
);

CREATE TABLE events (
    id             UUID PRIMARY KEY,
    name           TEXT NOT NULL,
    venue          TEXT NOT NULL,
    starts_at      TIMESTAMPTZ NOT NULL,
    sale_starts_at TIMESTAMPTZ NOT NULL,
    sale_ends_at   TIMESTAMPTZ NOT NULL,
    status         TEXT NOT NULL DEFAULT 'DRAFT',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_events_status CHECK (status IN ('DRAFT', 'PUBLISHED', 'CANCELLED', 'COMPLETED')),
    CONSTRAINT chk_events_sale_window CHECK (sale_ends_at > sale_starts_at)
);

CREATE INDEX idx_events_status_sale_window
    ON events (status, sale_starts_at, id);

CREATE TABLE ticket_categories (
    id         UUID PRIMARY KEY,
    event_id   UUID NOT NULL REFERENCES events (id) ON DELETE CASCADE,
    name       TEXT NOT NULL,
    price_idr  BIGINT NOT NULL,
    quota      INT NOT NULL,
    sold       INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_ticket_categories_price_non_negative CHECK (price_idr >= 0),
    CONSTRAINT chk_ticket_categories_quota_positive CHECK (quota > 0),
    CONSTRAINT chk_ticket_categories_sold_bounds CHECK (sold >= 0 AND sold <= quota),
    CONSTRAINT uq_ticket_categories_event_name UNIQUE (event_id, name)
);

CREATE INDEX idx_ticket_categories_event_id
    ON ticket_categories (event_id);

CREATE TABLE reservations (
    id          UUID PRIMARY KEY,
    user_id     UUID NOT NULL REFERENCES users (id),
    event_id    UUID NOT NULL REFERENCES events (id),
    category_id UUID NOT NULL REFERENCES ticket_categories (id),
    qty         INT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'HELD',
    expires_at  TIMESTAMPTZ NOT NULL,
    released_at TIMESTAMPTZ NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_reservations_qty_positive CHECK (qty > 0),
    CONSTRAINT chk_reservations_status CHECK (status IN ('HELD', 'CONVERTED', 'EXPIRED', 'RELEASED'))
);

CREATE INDEX idx_reservations_status_expires_at
    ON reservations (status, expires_at);

CREATE UNIQUE INDEX uq_reservations_user_event_held
    ON reservations (user_id, event_id)
    WHERE status = 'HELD';

CREATE INDEX idx_reservations_user_id
    ON reservations (user_id);

CREATE INDEX idx_reservations_category_id
    ON reservations (category_id);

CREATE TABLE orders (
    id             UUID PRIMARY KEY,
    user_id        UUID NOT NULL REFERENCES users (id),
    reservation_id UUID NOT NULL UNIQUE REFERENCES reservations (id),
    total_idr      BIGINT NOT NULL,
    status         TEXT NOT NULL DEFAULT 'PENDING_PAYMENT',
    payment_ref    TEXT NULL UNIQUE,
    version        INT NOT NULL DEFAULT 1,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_orders_total_non_negative CHECK (total_idr >= 0),
    CONSTRAINT chk_orders_status CHECK (status IN ('PENDING_PAYMENT', 'PAID', 'FAILED', 'EXPIRED')),
    CONSTRAINT chk_orders_version_positive CHECK (version >= 1)
);

CREATE INDEX idx_orders_user_id
    ON orders (user_id);

CREATE TABLE order_items (
    id             UUID PRIMARY KEY,
    order_id       UUID NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    category_id    UUID NOT NULL REFERENCES ticket_categories (id),
    qty            INT NOT NULL,
    unit_price_idr BIGINT NOT NULL,
    CONSTRAINT chk_order_items_qty_positive CHECK (qty > 0),
    CONSTRAINT chk_order_items_price_non_negative CHECK (unit_price_idr >= 0)
);

CREATE INDEX idx_order_items_order_id
    ON order_items (order_id);

CREATE TABLE idempotency_keys (
    key           TEXT NOT NULL,
    user_id       UUID NOT NULL REFERENCES users (id),
    request_hash  TEXT NOT NULL,
    response_code INT NOT NULL,
    response_body JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, key)
);

CREATE TABLE outbox_events (
    id             UUID PRIMARY KEY,
    aggregate_type TEXT NOT NULL,
    aggregate_id   UUID NOT NULL,
    event_type     TEXT NOT NULL,
    payload        JSONB NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ NULL
);

CREATE INDEX idx_outbox_events_unpublished
    ON outbox_events (created_at)
    WHERE published_at IS NULL;

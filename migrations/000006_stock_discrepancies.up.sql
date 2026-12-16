-- Stock reconciliation (W3-05): every difference found between the Redis counter stock:{category_id} and the
-- value PostgreSQL says it must hold, with what was done about it. Report mode only inserts rows here.

CREATE TABLE stock_discrepancies (
    id              UUID PRIMARY KEY,
    category_id     UUID NOT NULL REFERENCES ticket_categories (id),
    expected        INTEGER NOT NULL,
    -- NULL when the Redis key was missing (e.g. Redis restarted without persistence).
    actual          INTEGER NULL,
    -- The value written to Redis by WARMED_UP or FIXED; NULL for REPORTED.
    applied         INTEGER NULL,
    quota           INTEGER NOT NULL,
    sold            INTEGER NOT NULL,
    held            INTEGER NOT NULL,
    pending_payment INTEGER NOT NULL,
    action          TEXT NOT NULL,
    source          TEXT NOT NULL,
    detected_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_stock_discrepancies_action CHECK (action IN ('REPORTED', 'FIXED', 'DEFERRED', 'WARMED_UP')),
    CONSTRAINT chk_stock_discrepancies_source CHECK (source IN ('startup', 'worker', 'admin'))
);

CREATE INDEX idx_stock_discrepancies_category_detected ON stock_discrepancies (category_id, detected_at DESC);

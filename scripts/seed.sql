-- Idempotent development seed data (W1-01):
-- 1. Small test event (10 tickets total)
-- 2. Large load-test event (1,000 tickets total across 2 categories)

INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status)
VALUES
    (
        '11111111-1111-1111-1111-111111111111',
        'Indie Showcase Jakarta',
        'M Bloc Space, Jakarta',
        now() + INTERVAL '30 days',
        now() - INTERVAL '1 hour',
        now() + INTERVAL '29 days',
        'PUBLISHED'
    ),
    (
        '22222222-2222-2222-2222-222222222222',
        'Jakarta Stadium Flash Concert',
        'Gelora Bung Karno, Jakarta',
        now() + INTERVAL '60 days',
        now() - INTERVAL '1 hour',
        now() + INTERVAL '59 days',
        'PUBLISHED'
    )
ON CONFLICT (id) DO NOTHING;

INSERT INTO ticket_categories (id, event_id, name, price_idr, quota, sold)
VALUES
    (
        'aaaa1111-1111-1111-1111-111111111111',
        '11111111-1111-1111-1111-111111111111',
        'General Admission',
        150000,
        10,
        0
    ),
    (
        'bbbb1111-1111-1111-1111-111111111111',
        '22222222-2222-2222-2222-222222222222',
        'Festival Standing',
        750000,
        700,
        0
    ),
    (
        'bbbb2222-2222-2222-2222-222222222222',
        '22222222-2222-2222-2222-222222222222',
        'VIP Seated',
        1500000,
        300,
        0
    )
ON CONFLICT (id) DO NOTHING;

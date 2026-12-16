ALTER TABLE orders DROP COLUMN IF EXISTS confirmed_at;
DROP TABLE IF EXISTS ticket_emails;
DROP TABLE IF EXISTS tickets;
DROP TABLE IF EXISTS processed_messages;

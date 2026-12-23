-- +goose Up
-- Convert amount NUMERIC(12,2) dollars -> amount_cents BIGINT integer cents.
--
-- Ordering matters:
--   1. ADD COLUMN is metadata-only on partitioned tables in PG 11+.
--   2. The backfill UPDATE is the expensive step (touches every partition).
--   3. SET NOT NULL after backfill — succeeds because every row got a value.
--   4. DROP the MV *before* DROP COLUMN: the MV's rewrite rule references
--      events.amount, so DROP COLUMN would fail with a dependency error.
--   5. DROP COLUMN is metadata-only.
--   6. Rebuild the MV against amount_cents, reproducing the original shape
--      exactly (WHERE event_type = 'purchase', COUNT(*), the same GROUP BY).

ALTER TABLE events ADD COLUMN amount_cents BIGINT;

UPDATE events SET amount_cents = ROUND(amount * 100)::BIGINT;

ALTER TABLE events ALTER COLUMN amount_cents SET NOT NULL;

DROP MATERIALIZED VIEW IF EXISTS daily_purchases;

ALTER TABLE events DROP COLUMN amount;

CREATE MATERIALIZED VIEW daily_purchases AS
SELECT DATE_TRUNC('day', created_at) AS day,
    user_id,
    COUNT(*)                       AS purchase_count,
    SUM(amount_cents)              AS total_cents
FROM events
WHERE event_type = 'purchase'
GROUP BY DATE_TRUNC('day', created_at), user_id;

CREATE UNIQUE INDEX idx_daily_purchases_day_user
    ON daily_purchases (day, user_id);

-- +goose Down
-- Reverse: drop the current MV (references amount_cents), re-add amount,
-- backfill from cents, drop cents, rebuild the MV in its pre-Up shape.

DROP MATERIALIZED VIEW IF EXISTS daily_purchases;

ALTER TABLE events ADD COLUMN amount NUMERIC(12, 2);

UPDATE events SET amount = (amount_cents::NUMERIC / 100)::NUMERIC(12, 2);

ALTER TABLE events ALTER COLUMN amount SET NOT NULL;

ALTER TABLE events DROP COLUMN amount_cents;

CREATE MATERIALIZED VIEW daily_purchases AS
SELECT DATE_TRUNC('day', created_at) AS day,
    user_id,
    COUNT(*)                       AS purchase_count,
    SUM(amount)                    AS total_amount
FROM events
WHERE event_type = 'purchase'
GROUP BY DATE_TRUNC('day', created_at), user_id;

CREATE UNIQUE INDEX idx_daily_purchases_day_user
    ON daily_purchases (day, user_id);
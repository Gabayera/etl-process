-- +goose Up

CREATE
MATERIALIZED VIEW daily_purchases AS
SELECT DATE_TRUNC('day', created_at) AS day,
    user_id,
    COUNT(*)                       AS purchase_count,
    SUM(amount)                    AS total_amount
FROM events
WHERE event_type = 'purchase'
GROUP BY DATE_TRUNC('day', created_at), user_id;

CREATE UNIQUE INDEX idx_daily_purchases_day_user
    ON daily_purchases (day, user_id);

-- +goose Down

DROP
MATERIALIZED VIEW IF EXISTS daily_purchases;
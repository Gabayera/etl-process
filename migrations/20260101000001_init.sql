-- +goose Up

CREATE TABLE events
(
    id           UUID           NOT NULL,
    user_id      TEXT           NOT NULL,
    event_type   TEXT           NOT NULL,
    amount       NUMERIC(12, 2) NOT NULL,
    created_at   TIMESTAMPTZ    NOT NULL,
    processed_at TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_events_user_id ON events (user_id);
CREATE INDEX idx_events_created_at ON events (created_at);

-- +goose Down

DROP TABLE IF EXISTS events;
-- +goose Up

-- Create monthly partitions for 2024-2028 (60 partitions). Users can add more
-- later by creating another migration with just the new months. In production,
-- you would schedule this — pg_partisan or a cron job — to keep a rolling window.
-- +goose StatementBegin
DO
$$
DECLARE
y INT;
    m
INT;
    start_ts
TIMESTAMPTZ;
    end_ts
TIMESTAMPTZ;
    part
TEXT;
BEGIN
FOR y IN 2024..2028 LOOP
        FOR m IN 1..12 LOOP
            start_ts := make_timestamptz(y, m, 1, 0, 0, 0, 'UTC');
            end_ts
:= start_ts + INTERVAL '1 month';
            part
:= format('events_%s_%s', y, lpad(m::text, 2, '0'));
EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF events FOR VALUES FROM (%L) TO (%L)',
        part, start_ts, end_ts
        );
END LOOP;
END LOOP;
END $$;
-- +goose StatementEnd

-- +goose Down

-- +goose StatementBegin
DO
$$
DECLARE
part_name TEXT;
BEGIN
FOR part_name IN
SELECT tablename
FROM pg_tables
WHERE schemaname = 'public'
  AND tablename LIKE 'events_%' LOOP
        EXECUTE format('DROP TABLE IF EXISTS %I', part_name);
END LOOP;
END $$;
-- +goose StatementEnd
package loader

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"etl-process/internal/event"
)

var stagingColumns = []string{"id", "user_id", "event_type", "amount_cents", "created_at"}

type Loader struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Loader {
	return &Loader{pool: pool}
}

// Load writes events to Postgres via a CopyFrom into a temporary staging
// table followed by a single INSERT ... SELECT ... ON CONFLICT DO NOTHING
// merge into the real events table.
//
// Why two steps: pgx.CopyFrom (Postgres COPY protocol) is the fastest way to
// get rows into Postgres, but COPY cannot honor ON CONFLICT — it either
// inserts everything or aborts. So we COPY into an unconstrained temp table
// at full speed, then merge that into the real table where the primary key
// (id, created_at) can reject duplicates.
//
// The whole operation runs in one transaction: a mid-batch failure rolls
// back the staging COPY as well, so the next attempt starts from a clean
// slate. Combined with the ON CONFLICT merge this makes Load idempotent —
// re-processing the same batch inserts 0 rows on the second run.
//
// The returned int is the number of rows actually inserted into the real
// table (RowsAffected of the merge INSERT), NOT the number of rows copied
// into staging. Duplicates are excluded, which is what makes the pipeline's
// "inserted" log line meaningful.
func (l *Loader) Load(ctx context.Context, events []event.Event) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}

	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	const createStaging = `
	CREATE TEMP TABLE events_staging (
	id          UUID           NOT NULL,
	user_id     TEXT           NOT NULL,
	event_type  TEXT           NOT NULL,
	amount_cents BIGINT  NOT NULL,
	created_at  TIMESTAMPTZ    NOT NULL
	) ON COMMIT DROP`

	if _, err := tx.Exec(ctx, createStaging); err != nil {
		return 0, fmt.Errorf("create staging table: %w", err)
	}

	// Build the row matrix for CopyFrom. Allocating a [][]any of exactly
	// len(events) avoids reallocations during the copy.
	rows := make([][]any, len(events))
	for i, e := range events {
		rows[i] = []any{e.ID, e.UserID, e.EventType, e.AmountCents, e.CreatedAt}
	}

	if _, err := tx.CopyFrom(
		ctx,
		pgx.Identifier{"events_staging"},
		stagingColumns,
		pgx.CopyFromRows(rows),
	); err != nil {
		return 0, fmt.Errorf("copy to staging: %w", err)
	}

	// Merge staging → real table. The conflict target must be the full
	// primary key (id, created_at) because the table is partitioned on
	// created_at; Postgres requires the partition key in every unique
	// constraint, so the PK is composite.
	const merge = `
	INSERT INTO events (id, user_id, event_type, amount_cents, created_at)
	SELECT id, user_id, event_type, amount_cents, created_at
	FROM events_staging
	ON CONFLICT (id, created_at) DO NOTHING`

	tag, err := tx.Exec(ctx, merge)
	if err != nil {
		return 0, fmt.Errorf("merge from staging: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit tx: %w", err)
	}

	return int(tag.RowsAffected()), nil
}

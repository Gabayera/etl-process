//go:build integration

package loader

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"etl-process/internal/event"
	"etl-process/internal/testhelper"
)

func mustPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dsn := testhelper.Postgres(t)
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping postgres: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func mustCleanup(t *testing.T, pool *pgxpool.Pool, ids ...string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, id := range ids {
			_, _ = pool.Exec(ctx, "DELETE FROM events WHERE id = $1", id)
		}
	})
}

func testEvent(id, userID, eventType string, amountCents int64) event.Event {
	return event.Event{
		ID:          id,
		UserID:      userID,
		EventType:   eventType,
		AmountCents: amountCents,
		CreatedAt:   time.Now().UTC().Truncate(time.Microsecond),
	}
}

func TestLoadInsertsRows(t *testing.T) {
	pool := mustPool(t)

	id1 := uuid.NewString()
	id2 := uuid.NewString()
	mustCleanup(t, pool, id1, id2)

	l := New(pool)
	events := []event.Event{
		testEvent(id1, "user-a", "purchase", 1234),
		testEvent(id2, "user-b", "signup", 0),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	inserted, err := l.Load(ctx, events)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if inserted != 2 {
		t.Fatalf("expected 2 inserted, got %d", inserted)
	}

	rows, err := pool.Query(ctx,
		"SELECT id::text, user_id, event_type, amount_cents FROM events WHERE id = ANY($1::uuid[])",
		[]string{id1, id2})
	if err != nil {
		t.Fatalf("query back: %v", err)
	}
	defer rows.Close()

	got := map[string]event.Event{}
	for rows.Next() {
		var e event.Event
		if err := rows.Scan(&e.ID, &e.UserID, &e.EventType, &e.AmountCents); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got[e.ID] = e
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}

	if len(got) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(got))
	}
	if got[id1].UserID != "user-a" || got[id1].EventType != "purchase" || got[id1].AmountCents != 1234 {
		t.Fatalf("row id1 mismatch: %+v", got[id1])
	}
	if got[id2].UserID != "user-b" || got[id2].EventType != "signup" || got[id2].AmountCents != 0 {
		t.Fatalf("row id2 mismatch: %+v", got[id2])
	}
}

func TestLoadIsIdempotentOnDuplicateID(t *testing.T) {
	pool := mustPool(t)

	id := uuid.NewString()
	mustCleanup(t, pool, id)

	l := New(pool)
	e := testEvent(id, "user-x", "login", 500)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	inserted1, err := l.Load(ctx, []event.Event{e})
	if err != nil {
		t.Fatalf("first Load: %v", err)
	}
	if inserted1 != 1 {
		t.Fatalf("first Load: expected 1 inserted, got %d", inserted1)
	}

	inserted2, err := l.Load(ctx, []event.Event{e})
	if err != nil {
		t.Fatalf("second Load: %v", err)
	}
	if inserted2 != 0 {
		t.Fatalf("second Load: expected 0 inserted (conflict), got %d", inserted2)
	}

	var count int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM events WHERE id = $1", id).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 row, got %d", count)
	}
}

func TestLoadEmptySlice(t *testing.T) {
	pool := mustPool(t)
	l := New(pool)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	inserted, err := l.Load(ctx, nil)
	if err != nil {
		t.Fatalf("Load(nil): %v", err)
	}
	if inserted != 0 {
		t.Fatalf("expected 0 inserted, got %d", inserted)
	}
}

func TestLoadMixedFreshAndDuplicate(t *testing.T) {
	pool := mustPool(t)

	existingID := uuid.NewString()
	freshID := uuid.NewString()
	mustCleanup(t, pool, existingID, freshID)

	l := New(pool)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	existing := testEvent(existingID, "user-e", "signup", 100)
	fresh := testEvent(freshID, "user-f", "purchase", 999)

	if _, err := l.Load(ctx, []event.Event{existing}); err != nil {
		t.Fatalf("seed Load: %v", err)
	}

	inserted, err := l.Load(ctx, []event.Event{existing, fresh})
	if err != nil {
		t.Fatalf("mixed Load: %v", err)
	}
	if inserted != 1 {
		t.Fatalf("expected 1 inserted (only fresh), got %d", inserted)
	}
}

func TestLoadLargeBatch(t *testing.T) {
	pool := mustPool(t)
	l := New(pool)

	const n = 1000
	events := make([]event.Event, n)
	ids := make([]string, n)
	for i := range events {
		id := uuid.NewString()
		ids[i] = id
		events[i] = event.Event{
			ID:          id,
			UserID:      "user-batch",
			EventType:   "purchase",
			AmountCents: 100,
			CreatedAt:   time.Now().UTC().Truncate(time.Microsecond),
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	start := time.Now()
	inserted, err := l.Load(ctx, events)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("Load large batch: %v", err)
	}
	if inserted != n {
		t.Fatalf("expected %d inserted, got %d", n, inserted)
	}
	t.Logf("inserted %d events in %v (%.0f/s)",
		inserted, elapsed, float64(inserted)/elapsed.Seconds())

	mustCleanup(t, pool, ids...)
}

package transformer

import (
	"errors"
	"math"
	"testing"
	"time"

	"etl-process/internal/event"
)

// FuzzTransform throws arbitrary strings and int64 cents at Transform to find
// inputs that either:
//   - succeed but produce an invalid output (AmountCents < 0, empty UserID, etc.), or
//   - fail with an error that does NOT wrap ErrInvalid (breaks the contract
//     the pipeline relies on for errors.Is-based classification).
//
// Run seed corpus via `make test`. Run real fuzzing via:
//
//	go test -fuzz=FuzzTransform -fuzztime=30s ./internal/transformer/...
func FuzzTransform(f *testing.F) {
	// Seed corpus — good and bad inputs we already know about.
	good := event.Event{
		ID:          "550e8400-e29b-41d4-a716-446655440000",
		UserID:      "user-1",
		EventType:   "purchase",
		AmountCents: 1050,
		CreatedAt:   time.Now().UTC(),
	}
	f.Add(good.ID, good.UserID, good.EventType, good.AmountCents)

	// Well-formed UUID, bad everything else.
	f.Add("550e8400-e29b-41d4-a716-446655440001", "", "login", int64(500))
	f.Add("550e8400-e29b-41d4-a716-446655440002", "   ", "signup", int64(0))
	f.Add("550e8400-e29b-41d4-a716-446655440003", "user-x", "UNKNOWN", int64(10000))
	f.Add("550e8400-e29b-41d4-a716-446655440004", "user-x", "purchase", int64(-1))

	// Not a UUID at all.
	f.Add("not-a-uuid", "user-1", "purchase", int64(100))
	f.Add("", "user-1", "purchase", int64(100))

	// Extreme amounts.
	f.Add("550e8400-e29b-41d4-a716-446655440005", "user-x", "purchase", int64(math.MaxInt64))
	f.Add("550e8400-e29b-41d4-a716-446655440006", "user-x", "purchase", int64(math.MinInt64))

	f.Fuzz(func(t *testing.T, id, userID, eventType string, amountCents int64) {
		e := event.Event{
			ID:          id,
			UserID:      userID,
			EventType:   eventType,
			AmountCents: amountCents,
			CreatedAt:   time.Now().UTC(),
		}

		out, err := Transform(e)
		if err != nil {
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("Transform rejected input with non-ErrInvalid error: %v", err)
			}
			return
		}

		// If Transform succeeded, the output must satisfy the invariants the
		// pipeline and loader rely on.
		if out.AmountCents < 0 {
			t.Fatalf("Transform produced negative amount_cents: %d", out.AmountCents)
		}
		if out.UserID == "" {
			t.Fatalf("Transform produced empty UserID")
		}
		if out.EventType == "" {
			t.Fatalf("Transform produced empty EventType")
		}
	})
}

package transformer

import (
	"errors"
	"testing"
	"time"

	"etl-process/internal/event"
)

// FuzzTransform throws arbitrary strings and floats at Transform to find
// inputs that either:
//   - succeed but produce an invalid output (Amount < 0, empty UserID, etc.), or
//   - fail with an error that does NOT wrap ErrInvalid (breaks the contract
//     the pipeline relies on for errors.Is-based classification).
//
// Run seed corpus via `make test`. Run real fuzzing via:
//
//	go test -fuzz=FuzzTransform -fuzztime=30s ./internal/transformer/...
func FuzzTransform(f *testing.F) {
	// Seed corpus — good and bad inputs we already know about.
	good := event.Event{
		ID:        "550e8400-e29b-41d4-a716-446655440000",
		UserID:    "user-1",
		EventType: "purchase",
		Amount:    10.50,
		CreatedAt: time.Now().UTC(),
	}
	f.Add(good.ID, good.UserID, good.EventType, good.Amount)

	// Well-formed UUID, bad everything else.
	f.Add("550e8400-e29b-41d4-a716-446655440001", "", "login", 5.00)
	f.Add("550e8400-e29b-41d4-a716-446655440002", "   ", "signup", 0.0)
	f.Add("550e8400-e29b-41d4-a716-446655440003", "user-x", "UNKNOWN", 100.0)
	f.Add("550e8400-e29b-41d4-a716-446655440004", "user-x", "purchase", -1.0)

	// Not a UUID at all.
	f.Add("not-a-uuid", "user-1", "purchase", 1.0)
	f.Add("", "user-1", "purchase", 1.0)

	// Extreme amounts.
	f.Add("550e8400-e29b-41d4-a716-446655440005", "user-x", "purchase", 1e308)
	f.Add("550e8400-e29b-41d4-a716-446655440006", "user-x", "purchase", -1e308)

	f.Fuzz(func(t *testing.T, id, userID, eventType string, amount float64) {
		e := event.Event{
			ID:        id,
			UserID:    userID,
			EventType: eventType,
			Amount:    amount,
			CreatedAt: time.Now().UTC(),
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
		if out.Amount < 0 {
			t.Fatalf("Transform produced negative amount: %v", out.Amount)
		}
		if out.UserID == "" {
			t.Fatalf("Transform produced empty UserID")
		}
		if out.EventType == "" {
			t.Fatalf("Transform produced empty EventType")
		}
	})
}

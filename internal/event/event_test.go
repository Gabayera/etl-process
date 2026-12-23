package event

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestNewRandom(t *testing.T) {
	allowed := map[string]bool{
		"purchase": true, "signup": true, "login": true, "logout": true,
	}

	for i := 0; i < 200; i++ {
		e := NewRandom()

		if e.ID == "" {
			t.Fatal("ID is empty")
		}
		if _, err := uuid.Parse(e.ID); err != nil {
			t.Fatalf("ID is not a valid UUID: %v", err)
		}
		if e.UserID == "" {
			t.Fatal("UserID is empty")
		}
		if !allowed[e.EventType] {
			t.Fatalf("unexpected EventType: %q", e.EventType)
		}
		// NewRandom produces 100..100000 cents (1.00..1000.00 dollars).
		if e.AmountCents < 100 || e.AmountCents > 100000 {
			t.Fatalf("AmountCents out of range [100,100000]: %d", e.AmountCents)
		}
		if e.CreatedAt.IsZero() {
			t.Fatal("CreatedAt is zero")
		}
		if time.Since(e.CreatedAt) > time.Minute {
			t.Fatalf("CreatedAt is too old: %v", e.CreatedAt)
		}
	}
}

func TestNewRandomBatch(t *testing.T) {
	events := NewRandomBatch(200)
	if len(events) != 200 {
		t.Fatalf("expected 200 events, got %d", len(events))
	}
	seen := make(map[string]struct{}, len(events))
	for _, e := range events {
		if _, ok := seen[e.ID]; ok {
			t.Fatalf("duplicate ID: %s", e.ID)
		}
		seen[e.ID] = struct{}{}
	}
}

func TestNewRandomBatchZero(t *testing.T) {
	if got := NewRandomBatch(0); len(got) != 0 {
		t.Fatalf("expected 0 events, got %d", len(got))
	}
}

package transformer

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"etl-process/internal/event"
)

func validEvent() event.Event {
	return event.Event{
		ID:          uuid.NewString(),
		UserID:      "user-1",
		EventType:   "purchase",
		AmountCents: 1050,
		CreatedAt:   time.Now().UTC(),
	}
}

func TestTransformValid(t *testing.T) {
	in := validEvent()
	out, err := Transform(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.ID != in.ID || out.UserID != in.UserID || out.EventType != in.EventType {
		t.Fatal("transform mutated identity fields")
	}
	if out.AmountCents != in.AmountCents {
		t.Fatalf("amount_cents changed: want %d got %d", in.AmountCents, out.AmountCents)
	}
}

func TestTransformRejectsBadUUID(t *testing.T) {
	in := validEvent()
	in.ID = "not-a-uuid"
	_, err := Transform(in)
	if err == nil {
		t.Fatal("expected error for invalid UUID")
	}
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
}

func TestTransformRejectsEmptyUserID(t *testing.T) {
	in := validEvent()
	in.UserID = ""
	if _, err := Transform(in); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
}

func TestTransformRejectsWhitespaceUserID(t *testing.T) {
	in := validEvent()
	in.UserID = "   "
	if _, err := Transform(in); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
}

func TestTransformRejectsUnknownEventType(t *testing.T) {
	in := validEvent()
	in.EventType = "hacked"
	if _, err := Transform(in); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
}

func TestTransformNormalizesEventType(t *testing.T) {
	in := validEvent()
	in.EventType = "PURCHASE"
	out, err := Transform(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.EventType != "purchase" {
		t.Fatalf("expected lowercase purchase, got %q", out.EventType)
	}
}

func TestTransformTrimsUserID(t *testing.T) {
	in := validEvent()
	in.UserID = "  user-1  "
	out, err := Transform(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.UserID != "user-1" {
		t.Fatalf("expected trimmed user-1, got %q", out.UserID)
	}
}

func TestTransformRejectsNegativeAmount(t *testing.T) {
	in := validEvent()
	in.AmountCents = -1
	if _, err := Transform(in); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
}

// Zero cents (0.00) is a valid amount — signup/login events carry it.
// This is the lower boundary of the valid range; the upper boundary is not
// enforced in Transform (any non-negative int64 is accepted).
func TestTransformAcceptsZeroAmountCents(t *testing.T) {
	in := validEvent()
	in.AmountCents = 0
	out, err := Transform(in)
	if err != nil {
		t.Fatalf("unexpected error for zero amount_cents: %v", err)
	}
	if out.AmountCents != 0 {
		t.Fatalf("expected 0, got %d", out.AmountCents)
	}
}

// Large but non-negative int64 values pass Transform unchanged.
func TestTransformPreservesLargeAmountCents(t *testing.T) {
	in := validEvent()
	in.AmountCents = 99999999
	out, err := Transform(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.AmountCents != 99999999 {
		t.Fatalf("expected 99999999, got %d", out.AmountCents)
	}
}

func TestTransformRejectsZeroCreatedAt(t *testing.T) {
	in := validEvent()
	in.CreatedAt = time.Time{}
	if _, err := Transform(in); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
}

func TestTransformBatchSplitsValidAndRejected(t *testing.T) {
	good := validEvent()
	bad := validEvent()
	bad.UserID = ""

	valid, rejected := TransformBatch([]event.Event{good, bad})
	if len(valid) != 1 {
		t.Fatalf("expected 1 valid, got %d", len(valid))
	}
	if len(rejected) != 1 {
		t.Fatalf("expected 1 rejected, got %d", len(rejected))
	}
	if rejected[0].Event.UserID != "" {
		t.Fatalf("rejected event mismatch: %+v", rejected[0].Event)
	}
	if rejected[0].Reason == "" {
		t.Fatal("expected non-empty reason")
	}
}

func TestTransformBatchEmpty(t *testing.T) {
	valid, rejected := TransformBatch(nil)
	if len(valid) != 0 || len(rejected) != 0 {
		t.Fatalf("expected empty, got %d valid %d rejected", len(valid), len(rejected))
	}
}

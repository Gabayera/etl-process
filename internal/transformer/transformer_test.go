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
		ID:        uuid.NewString(),
		UserID:    "user-1",
		EventType: "purchase",
		Amount:    10.50,
		CreatedAt: time.Now().UTC(),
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
	if out.Amount != in.Amount {
		t.Fatalf("amount changed: want %v got %v", in.Amount, out.Amount)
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
	in.Amount = -0.01
	if _, err := Transform(in); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
}

func TestTransformRoundsAmount(t *testing.T) {
	in := validEvent()
	in.Amount = 10.999
	out, err := Transform(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.Amount != 11.00 {
		t.Fatalf("expected 11.00, got %v", out.Amount)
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

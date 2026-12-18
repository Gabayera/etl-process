package transformer

import (
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/google/uuid"

	"etl-process/internal/event"
)

// ErrInvalid is the sentinel error wrapped by every Transform rejection so
// callers can use errors.Is to distinguish validation failures from other
// errors.
var ErrInvalid = errors.New("invalid event")

type Rejection struct {
	Event  event.Event
	Reason string
}

var allowedTypes = map[string]bool{
	"purchase": true,
	"signup":   true,
	"login":    true,
	"logout":   true,
}


func Transform(e event.Event) (event.Event, error) {
	if _, err := uuid.Parse(e.ID); err != nil {
		return event.Event{}, fmt.Errorf("%w: bad uuid %q", ErrInvalid, e.ID)
	}

	e.UserID = strings.TrimSpace(e.UserID)
	if e.UserID == "" {
		return event.Event{}, fmt.Errorf("%w: empty user_id", ErrInvalid)
	}

	e.EventType = strings.ToLower(strings.TrimSpace(e.EventType))
	if !allowedTypes[e.EventType] {
		return event.Event{}, fmt.Errorf("%w: unknown event_type %q", ErrInvalid, e.EventType)
	}

	if e.Amount < 0 {
		return event.Event{}, fmt.Errorf("%w: negative amount %v", ErrInvalid, e.Amount)
	}
	e.Amount = math.Round(e.Amount*100) / 100

	if e.CreatedAt.IsZero() {
		return event.Event{}, fmt.Errorf("%w: zero created_at", ErrInvalid)
	}

	return e, nil
}


func TransformBatch(events []event.Event) ([]event.Event, []Rejection) {
	valid := make([]event.Event, 0, len(events))
	rejected := make([]Rejection, 0)

	for _, e := range events {
		out, err := Transform(e)
		if err != nil {
			rejected = append(rejected, Rejection{Event: e, Reason: err.Error()})
			continue
		}
		valid = append(valid, out)
	}

	return valid, rejected
}

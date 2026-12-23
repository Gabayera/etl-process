package event

import (
	"fmt"
	"math/rand"
	"time"

	"github.com/google/uuid"
)

type Event struct {
	ID          string    `json:"id"`
	UserID      string    `json:"user_id"`
	EventType   string    `json:"event_type"`
	AmountCents int64     `json:"amount_cents"`
	CreatedAt   time.Time `json:"created_at"`
}

func NewRandom() Event {
	var e Event

	e.ID = uuid.NewString()
	e.UserID = fmt.Sprintf("user-%d", rand.Intn(10000))

	eventTypes := [...]string{"purchase", "signup", "login", "logout"}
	e.EventType = eventTypes[rand.Intn(len(eventTypes))]

	e.AmountCents = int64(rand.Intn(99901) + 100)
	e.CreatedAt = time.Now().UTC()

	return e
}

func NewRandomBatch(n int) []Event {
	if n <= 0 {
		return []Event{}
	}

	events := make([]Event, n)
	for i := 0; i < n; i++ {
		events[i] = NewRandom()
	}
	return events
}

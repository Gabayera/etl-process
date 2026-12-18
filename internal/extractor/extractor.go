package extractor

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/segmentio/kafka-go"

	"etl-process/internal/event"
)

type Extractor struct {
	reader *kafka.Reader
}

func New(brokers []string, topic, groupID string) (*Extractor, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("no brokers provided")
	}
	if topic == "" {
		return nil, fmt.Errorf("topic must not be empty")
	}
	if groupID == "" {
		return nil, fmt.Errorf("group id must not be empty")
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		Topic:       topic,
		GroupID:     groupID,
		StartOffset: kafka.FirstOffset,
		MinBytes:    1,
		MaxBytes:    10e6,
	})

	return &Extractor{reader: reader}, nil
}

// Fetch reads up to max events from Kafka.
//
// It returns the events plus a commit function. The caller MUST call commit
// only after it has durably written the events downstream (e.g. to Postgres).
// Committing after a successful write gives at-least-once semantics.
//
// If ctx expires or the reader errors after at least one event was already
// collected, Fetch returns the partial batch with a working commit function
// and a nil error. If zero events were collected, it returns the underlying
// error so the caller can distinguish "nothing to do" from "partial batch".
func (e *Extractor) Fetch(ctx context.Context, max int) ([]event.Event, func(context.Context) error, error) {
	if max <= 0 {
		return nil, nil, fmt.Errorf("max must be > 0, got %d", max)
	}

	events := make([]event.Event, 0, max)
	msgs := make([]kafka.Message, 0, max)

	for i := 0; i < max; i++ {
		msg, err := e.reader.ReadMessage(ctx)
		if err != nil {
			if len(events) > 0 {
				return events, e.commitFunc(msgs), nil
			}
			return nil, nil, err
		}

		var ev event.Event
		if err := json.Unmarshal(msg.Value, &ev); err != nil {
			// In production this should be sent to a DLQ instead of aborting
			// the whole batch. Kept fatal here to keep Part 2 simple.
			return nil, nil, fmt.Errorf("unmarshal offset %d: %w", msg.Offset, err)
		}

		msgs = append(msgs, msg)
		events = append(events, ev)
	}

	return events, e.commitFunc(msgs), nil
}

func (e *Extractor) commitFunc(msgs []kafka.Message) func(context.Context) error {
	return func(ctx context.Context) error {
		return e.reader.CommitMessages(ctx, msgs...)
	}
}

func (e *Extractor) Close() error {
	return e.reader.Close()
}

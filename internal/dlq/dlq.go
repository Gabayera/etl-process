package dlq

import (
	"context"
	"encoding/json"
	"etl-process/internal/event"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

type Message struct {
	Event    event.Event `json:"event"`
	Reason   string      `json:"reason"`
	FailedAt time.Time   `json:"failed_at"`
}

func Decode(b []byte) (Message, error) {
	var message Message
	if err := json.Unmarshal(b, &message); err != nil {
		return Message{}, fmt.Errorf("decode DLQ message: %w", err)
	}
	return message, nil
}

type Writer struct {
	writer    *kafka.Writer
	transport *kafka.Transport
}

func New(brokers []string, topic string) (*Writer, error) {
	w, transport := newKafkaWriter(brokers, topic)

	return &Writer{
		writer:    w,
		transport: transport,
	}, nil
}

func newKafkaWriter(brokers []string, topic string) (*kafka.Writer, *kafka.Transport) {
	transport := &kafka.Transport{}
	return &kafka.Writer{
		Addr:      kafka.TCP(brokers...),
		Topic:     topic,
		Balancer:  &kafka.Hash{},
		Transport: transport,
	}, transport
}

func (w *Writer) Send(ctx context.Context, e event.Event, reason string) error {
	playload, err := json.Marshal(
		Message{
			Event:    e,
			Reason:   reason,
			FailedAt: time.Now().UTC(),
		},
	)
	if err != nil {
		return fmt.Errorf("marshal DLQ message: %w", err)
	}

	msg := kafka.Message{
		Key:   []byte(e.UserID),
		Value: playload,
	}

	if err := w.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("write DLQ message: %w", err)
	}

	return nil
}

func (w *Writer) Close() error {
	err := w.writer.Close()
	w.transport.CloseIdleConnections()
	return err
}

func Replay(
	ctx context.Context,
	brokers []string,
	dlqTopic, targetTopic, groupID string,
	limit int,
) (int, error) {
	if limit < 0 {
		return 0, fmt.Errorf("replay limit cannot be negative")
	}

	// Create a reader for the DLQ topic.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		GroupID:     groupID,
		Topic:       dlqTopic,
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	// Create a writer for the target topic.
	writer, transport := newKafkaWriter(brokers, targetTopic)
	defer transport.CloseIdleConnections()
	defer writer.Close()

	count := 0

	for limit == 0 || count < limit {
		// Fetch without automatically committing the offset.
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return count, nil
			}
			return count, fmt.Errorf("read DLQ message: %w", err)
		}

		// Decode the DLQ message.
		decoded, err := Decode(msg.Value)
		if err != nil {
			return count, fmt.Errorf("decode DLQ message: %w", err)
		}

		payload, err := json.Marshal(decoded.Event)
		if err != nil {
			return count, fmt.Errorf("marshal replay event: %w", err)
		}

		err = writer.WriteMessages(ctx, kafka.Message{
			Key:   []byte(decoded.Event.UserID),
			Value: payload,
		})
		if err != nil {
			return count, fmt.Errorf("publish replay event: %w", err)
		}

		if err := reader.CommitMessages(ctx, msg); err != nil {
			return count, fmt.Errorf("commit DLQ message: %w", err)
		}

		count++
	}

	return count, nil
}

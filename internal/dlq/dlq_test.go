//go:build integration

package dlq

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"

	"etl-process/internal/event"
	"etl-process/internal/testhelper"
)

func createTopic(t *testing.T, brokers []string, topic string) {
	t.Helper()
	conn, err := kafka.Dial("tcp", brokers[0])
	if err != nil {
		t.Fatalf("dial broker: %v", err)
	}
	defer conn.Close()
	ctrl, err := conn.Controller()
	if err != nil {
		t.Fatalf("controller: %v", err)
	}
	ctrlConn, err := kafka.Dial("tcp", net.JoinHostPort(ctrl.Host, strconv.Itoa(ctrl.Port)))
	if err != nil {
		t.Fatalf("dial controller: %v", err)
	}
	defer ctrlConn.Close()
	if err := ctrlConn.CreateTopics(kafka.TopicConfig{
		Topic: topic, NumPartitions: 1, ReplicationFactor: 1,
	}); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	waitForTopic(t, brokers, topic)
}

func waitForTopic(t *testing.T, brokers []string, topic string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if topicServing(brokers, topic) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("topic %q did not become ready within 20s", topic)
}

func topicServing(brokers []string, topic string) bool {
	conn, err := kafka.Dial("tcp", brokers[0])
	if err != nil {
		return false
	}
	parts, err := conn.ReadPartitions(topic)
	conn.Close()
	if err != nil || len(parts) == 0 {
		return false
	}

	for _, p := range parts {
		if p.Error != nil || p.Leader.Host == "" || p.Leader.Port == 0 {
			return false
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		leaderConn, err := kafka.DialLeader(ctx, "tcp", brokers[0], topic, p.ID)
		if err != nil {
			cancel()
			return false
		}
		_, _, err = leaderConn.ReadOffsets()
		leaderConn.Close()
		cancel()
		if err != nil {
			return false
		}
	}
	return true
}

func TestWriterSendAndReadBack(t *testing.T) {
	brokers := []string{testhelper.Kafka(t)}
	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	dlqTopic := "events.dlq.writer." + suffix
	createTopic(t, brokers, dlqTopic)

	w, err := New(brokers, dlqTopic)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	bad := event.Event{
		ID:          uuid.NewString(),
		UserID:      "",
		EventType:   "purchase",
		AmountCents: 1000,
		CreatedAt:   time.Now().UTC(),
	}
	reason := "empty user_id"

	if err := w.Send(ctx, bad, reason); err != nil {
		t.Fatalf("Send: %v", err)
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		Topic:       dlqTopic,
		StartOffset: kafka.FirstOffset,
		MinBytes:    1,
		MaxBytes:    10e6,
	})
	defer r.Close()

	msg, err := r.ReadMessage(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}

	decoded, err := Decode(msg.Value)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if decoded.Event.ID != bad.ID {
		t.Fatalf("event ID mismatch: want %s got %s", bad.ID, decoded.Event.ID)
	}
	if decoded.Reason != reason {
		t.Fatalf("reason mismatch: want %q got %q", reason, decoded.Reason)
	}
	if decoded.FailedAt.IsZero() {
		t.Fatal("FailedAt is zero")
	}
}

func TestReplay(t *testing.T) {
	brokers := []string{testhelper.Kafka(t)}
	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	dlqTopic := "events.dlq.replay." + suffix
	targetTopic := "events.raw.replay." + suffix
	groupID := "replay-" + suffix
	createTopic(t, brokers, dlqTopic)
	createTopic(t, brokers, targetTopic)

	w, err := New(brokers, dlqTopic)
	if err != nil {
		t.Fatalf("New dlq writer: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	e := event.Event{
		ID:          uuid.NewString(),
		UserID:      "user-1",
		EventType:   "purchase",
		AmountCents: 100,
		CreatedAt:   time.Now().UTC(),
	}
	if err := w.Send(ctx, e, "test"); err != nil {
		t.Fatalf("dlq Send: %v", err)
	}
	w.Close()

	replayed, err := Replay(ctx, brokers, dlqTopic, targetTopic, groupID, 1)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if replayed != 1 {
		t.Fatalf("replayed = %d, want 1", replayed)
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers, Topic: targetTopic, StartOffset: kafka.FirstOffset,
		MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()

	msg, err := r.ReadMessage(ctx)
	if err != nil {
		t.Fatalf("read target: %v", err)
	}
	if string(msg.Key) != "user-1" {
		t.Fatalf("key = %q, want user-1", string(msg.Key))
	}
}

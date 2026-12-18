//go:build integration

package producer

import (
	"context"
	"encoding/json"
	"net"
	"strconv"
	"testing"
	"time"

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
		t.Fatalf("find controller: %v", err)
	}

	ctrlConn, err := kafka.Dial("tcp", net.JoinHostPort(ctrl.Host, strconv.Itoa(ctrl.Port)))
	if err != nil {
		t.Fatalf("dial controller: %v", err)
	}
	defer ctrlConn.Close()

	if err := ctrlConn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     1,
		ReplicationFactor: 1,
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

func TestProducerPublishAndReadBack(t *testing.T) {
	brokers := []string{testhelper.Kafka(t)}
	topic := "events.test." + strconv.FormatInt(time.Now().UnixNano(), 10)
	createTopic(t, brokers, topic)

	p, err := New(brokers, topic)
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}
	defer p.Close()

	events := event.NewRandomBatch(5)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := p.Publish(ctx, events...); err != nil {
		t.Fatalf("publish: %v", err)
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		Topic:       topic,
		StartOffset: kafka.FirstOffset,
		MinBytes:    1,
		MaxBytes:    10e6,
	})
	defer r.Close()

	got := make(map[string]event.Event, len(events))
	for i := 0; i < len(events); i++ {
		msg, err := r.ReadMessage(ctx)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		var e event.Event
		if err := json.Unmarshal(msg.Value, &e); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		got[e.ID] = e
	}

	if len(got) != len(events) {
		t.Fatalf("expected %d unique events, got %d", len(events), len(got))
	}
	for _, want := range events {
		if _, ok := got[want.ID]; !ok {
			t.Fatalf("missing event %s", want.ID)
		}
	}
}

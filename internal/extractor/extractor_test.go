//go:build integration

package extractor

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"etl-process/internal/event"
	"etl-process/internal/producer"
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

func TestFetchReadsPublishedEvents(t *testing.T) {
	brokers := []string{testhelper.Kafka(t)}
	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	topic := "events.ext.read." + suffix
	groupID := "ext-read-" + suffix
	createTopic(t, brokers, topic)

	p, err := producer.New(brokers, topic)
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	want := event.NewRandomBatch(5)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if err := p.Publish(ctx, want...); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("close producer: %v", err)
	}

	ex, err := New(brokers, topic, groupID)
	if err != nil {
		t.Fatalf("extractor: %v", err)
	}
	defer ex.Close()

	got, commit, err := ex.Fetch(ctx, len(want))
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("want %d events, got %d", len(want), len(got))
	}

	seen := make(map[string]event.Event, len(got))
	for _, e := range got {
		seen[e.ID] = e
	}
	for _, w := range want {
		g, ok := seen[w.ID]
		if !ok {
			t.Fatalf("missing event %s", w.ID)
		}
		if g.UserID != w.UserID {
			t.Fatalf("user mismatch: want %q got %q", w.UserID, g.UserID)
		}
		if g.EventType != w.EventType {
			t.Fatalf("type mismatch: want %q got %q", w.EventType, g.EventType)
		}
		if g.AmountCents != w.AmountCents {
			t.Fatalf("amount_cents mismatch: want %d got %d", w.AmountCents, g.AmountCents)
		}
	}

	if err := commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func TestFetchTimesOutWhenTopicEmpty(t *testing.T) {
	brokers := []string{testhelper.Kafka(t)}
	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	topic := "events.ext.empty." + suffix
	groupID := "ext-empty-" + suffix
	createTopic(t, brokers, topic)

	ex, err := New(brokers, topic, groupID)
	if err != nil {
		t.Fatalf("extractor: %v", err)
	}
	defer ex.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	_, _, err = ex.Fetch(ctx, 1)
	if err == nil {
		t.Fatal("expected error from empty topic, got nil")
	}
	t.Logf("got expected error: %v", err)
}

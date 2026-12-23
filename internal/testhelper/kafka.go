//go:build integration

package testhelper

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/modules/kafka"
)

var (
	kafkaOnce    sync.Once
	kafkaBrokers string
	kafkaErr     error
)

// Kafka returns a comma-separated list of "host:port" brokers from a Kafka
// container started via testcontainers-go. The container is started on the
// first call in this test process and reused by every subsequent call.
//
// First-run note: the confluentinc/confluent-local:7.5.0 image is ~1GB.
// If it's not in the local Docker cache, the first call will spend several
// minutes pulling it. The Makefile pre-pulls it (`docker pull`) before
// running tests, but the 15-minute timeout here covers the case where
// someone runs `go test` directly.
func Kafka(t *testing.T) string {
	t.Helper()

	kafkaOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
		defer cancel()

		c, err := kafka.Run(ctx, "confluentinc/confluent-local:7.5.0")
		if err != nil {
			kafkaErr = fmt.Errorf("start kafka container: %w", err)
			return
		}

		brokers, err := c.Brokers(ctx)
		if err != nil {
			kafkaErr = fmt.Errorf("get kafka brokers: %w", err)
			return
		}

		kafkaBrokers = strings.Join(brokers, ",")
	})

	if kafkaErr != nil {
		t.Fatalf("kafka testcontainer: %v", kafkaErr)
	}
	return kafkaBrokers
}

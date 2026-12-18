package main

import (
	"context"
	"etl-process/internal/config"
	"etl-process/internal/dlq"
	"flag"
	"fmt"
	"log"
	"os/signal"
	"syscall"
)

func main() {
	limit := flag.Int("limit", 0, "max messages to replay (0 = unlimited)")
	flag.Parse()

	if err := run(*limit); err != nil {
		log.Fatalf("fatal: %v", err)
	}
}

func run(limit int) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	groupID := cfg.KafkaGroupID + "-replay"
	replayed, err := dlq.Replay(ctx, cfg.KafkaBrokers, cfg.KafkaDLQTopic, cfg.KafkaTopic, groupID, limit)
	if err != nil {
		return fmt.Errorf("replay: %w", err)
	}

	log.Printf("replayed %d messages from %s to %s", replayed, cfg.KafkaDLQTopic, cfg.KafkaTopic)
	return nil
}

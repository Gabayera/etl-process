package main

import (
	"context"
	"log"
	"time"

	"etl-process/internal/config"
	"etl-process/internal/event"
	"etl-process/internal/producer"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	p, err := producer.New(cfg.KafkaBrokers, cfg.KafkaTopic)
	if err != nil {
		log.Fatalf("create producer: %v", err)
	}
	defer func() {
		if cerr := p.Close(); cerr != nil {
			log.Printf("close producer: %v", cerr)
		}
	}()

	events := event.NewRandomBatch(cfg.Count)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := p.Publish(ctx, events...); err != nil {
		log.Fatalf("publish: %v", err)
	}

	log.Printf("published %d events to topic %q", len(events), cfg.KafkaTopic)
}

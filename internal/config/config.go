package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	KafkaBrokers        []string
	KafkaTopic          string
	KafkaGroupID        string
	PostgresDSN         string
	KafkaDLQTopic       string
	CircuitThreshold    int
	CircuitTimeout      time.Duration
	Count               int
	HTTPAddr            string
	PGMaxConns          int
	PGMinConns          int
	PGMaxConnLifetime   time.Duration
	PGMaxConnIdleTime   time.Duration
	PGHealthCheckPeriod time.Duration
}

func Load() (Config, error) {
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return Config{}, fmt.Errorf("load .env: %w", err)
	}

	thresholdStr := getenv("CIRCUIT_THRESHOLD", "5")
	threshold, err := strconv.Atoi(thresholdStr)
	if err != nil {
		return Config{}, fmt.Errorf("invalid CIRCUIT_THRESHOLD %q: %w", thresholdStr, err)
	}
	if threshold <= 0 {
		return Config{}, fmt.Errorf("CIRCUIT_THRESHOLD must be > 0, got %d", threshold)
	}

	timeoutStr := getenv("CIRCUIT_TIMEOUT", "30s")
	timeout, err := time.ParseDuration(timeoutStr)
	if err != nil {
		return Config{}, fmt.Errorf("invalid CIRCUIT_TIMEOUT %q: %w", timeoutStr, err)
	}
	if timeout <= 0 {
		return Config{}, fmt.Errorf("CIRCUIT_TIMEOUT must be > 0, got %s", timeout)
	}

	countStr := getenv("COUNT", "100")
	count, err := strconv.Atoi(countStr)
	if err != nil {
		return Config{}, fmt.Errorf("invalid COUNT %q: %w", countStr, err)
	}
	if count <= 0 {
		return Config{}, fmt.Errorf("COUNT must be > 0, got %d", count)
	}

	pgMaxConesStr := getenv("PG_MAX_CONNS", "10")
	pgMaxConns, err := strconv.Atoi(pgMaxConesStr)
	if err != nil {
		return Config{}, fmt.Errorf("invalid PG_MAX_CONNS %q: %w", pgMaxConesStr, err)
	}
	if pgMaxConns < 0 {
		return Config{}, fmt.Errorf("PG_MAX_CONNS must be >= 0, got %d", pgMaxConns)
	}

	pgMinConnsStr := getenv("PG_MIN_CONNS", "2")
	pgMinConns, err := strconv.Atoi(pgMinConnsStr)
	if err != nil {
		return Config{}, fmt.Errorf("invalid PG_MIN_CONNS %q: %w", pgMinConnsStr, err)
	}
	if pgMinConns < 0 || pgMinConns >= pgMaxConns {
		return Config{}, fmt.Errorf("PG_MIN_CONNS must be >= 0, got %d", pgMinConns)
	}

	pgMaxConnLifetimeStr := getenv("PG_MAX_CONN_LIFETIME", "5m")
	pgMaxConnLifetime, err := time.ParseDuration(pgMaxConnLifetimeStr)
	if err != nil {
		return Config{}, fmt.Errorf("invalid PG_MAX_CONN_LIFETIME %q: %w", pgMaxConnLifetimeStr, err)
	}
	if pgMaxConnLifetime <= 0 {
		return Config{}, fmt.Errorf("PG_MAX_CONN_LIFETIME must be >= 0, got %s", pgMaxConnLifetime)
	}

	pgMaxConnIdleTimeStr := getenv("PG_MAX_CONN_IDLE_TIME", "5m")
	pgMaxConnIdleTime, err := time.ParseDuration(pgMaxConnIdleTimeStr)
	if err != nil {
		return Config{}, fmt.Errorf("invalid PG_MAX_CONN_IDLE_TIME %q: %w", pgMaxConnIdleTimeStr, err)
	}
	if pgMaxConnIdleTime <= 0 {
		return Config{}, fmt.Errorf("PG_MAX_CONN_IDLE_TIME must be > 0, got %s", pgMaxConnIdleTime)
	}

	pgHealthCheckPeriodStr := getenv("PG_HEALTH_CHECK_PERIOD", "1m")
	pgHealthCheckPeriod, err := time.ParseDuration(pgHealthCheckPeriodStr)
	if err != nil {
		return Config{}, fmt.Errorf("invalid PG_HEALTH_CHECK_PERIOD %q: %w", pgHealthCheckPeriodStr, err)
	}
	if pgHealthCheckPeriod <= 0 {
		return Config{}, fmt.Errorf("PG_HEALTH_CHECK_PERIOD must be > 0, got %s", pgHealthCheckPeriod)
	}

	cfg := Config{
		KafkaBrokers:        splitBrokers(getenv("KAFKA_BROKERS", "localhost:9092")),
		KafkaTopic:          getenv("KAFKA_TOPIC", "events.raw"),
		KafkaGroupID:        getenv("KAFKA_GROUP_ID", "etl-consumer"),
		PostgresDSN:         getenv("POSTGRES_DSN", "postgres://etl:etl@localhost:5433/etl?sslmode=disable"),
		KafkaDLQTopic:       getenv("KAFKA_DLQ_TOPIC", "events.dlq"),
		CircuitThreshold:    threshold,
		CircuitTimeout:      timeout,
		Count:               count,
		HTTPAddr:            getenv("HTTP_ADDR", ":8080"),
		PGMaxConns:          pgMaxConns,
		PGMinConns:          pgMinConns,
		PGMaxConnLifetime:   pgMaxConnLifetime,
		PGMaxConnIdleTime:   pgMaxConnIdleTime,
		PGHealthCheckPeriod: pgHealthCheckPeriod,
	}

	return cfg, nil
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func splitBrokers(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

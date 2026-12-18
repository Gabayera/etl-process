package main

import (
	"context"
	"errors"
	"etl-process/internal/circuit"
	"etl-process/internal/config"
	"etl-process/internal/dlq"
	"etl-process/internal/extractor"
	"etl-process/internal/health"
	"etl-process/internal/loader"
	"etl-process/internal/metrics"
	"etl-process/internal/pipeline"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

const batchSize = 100

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	poolCfg, err := pgxpool.ParseConfig(cfg.PostgresDSN)
	if err != nil {
		return fmt.Errorf("parse postgres config: %w", err)
	}
	poolCfg.MaxConns = int32(cfg.PGMaxConns)
	poolCfg.MinConns = int32(cfg.PGMinConns)
	poolCfg.MaxConnLifetime = cfg.PGMaxConnLifetime
	poolCfg.MaxConnIdleTime = cfg.PGMaxConnIdleTime
	poolCfg.HealthCheckPeriod = cfg.PGHealthCheckPeriod

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return fmt.Errorf("pgxpool: %w", err)
	}
	defer pool.Close()

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = pool.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}

	dlqWriter, err := dlq.New(cfg.KafkaBrokers, cfg.KafkaDLQTopic)
	if err != nil {
		return fmt.Errorf("dlq.New: %w", err)
	}
	defer dlqWriter.Close()

	ext, err := extractor.New(cfg.KafkaBrokers, cfg.KafkaTopic, cfg.KafkaGroupID)
	if err != nil {
		return fmt.Errorf("extractor.New: %w", err)
	}
	defer ext.Close()

	m := metrics.New()
	l := loader.New(pool)
	p := pipeline.New(ext, l, dlqWriter, batchSize, m)
	p.SetCircuit(circuit.New(cfg.CircuitThreshold, cfg.CircuitTimeout))

	var registerer prometheus.Registerer = m.Registry
	h := &health.Handler{Pinger: pool.Ping, Registry: &registerer}
	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: h.Routes()}
	go func() {
		slog.Info("http server starting", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("http server", "err", err)
		}
	}()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			slog.Error("http shutdown", "err", err)
		}
	}()

	slog.Info("consumer starting",
		"topic", cfg.KafkaTopic,
		"group", cfg.KafkaGroupID,
		"dlq", cfg.KafkaDLQTopic,
		"batchSize", batchSize,
		"circuitThreshold", cfg.CircuitThreshold,
		"circuitTimeout", cfg.CircuitTimeout.String(),
		"pgMaxConns", cfg.PGMaxConns,
		"pgMinConns", cfg.PGMinConns,
	)

	if err := p.Run(ctx); err != nil {
		return fmt.Errorf("pipeline.Run: %w", err)
	}

	slog.Info("consumer stopped cleanly")

	return nil
}

func main() {

	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	if err := run(); err != nil {
		log.Fatalf("fatal: %v", err)
	}
}

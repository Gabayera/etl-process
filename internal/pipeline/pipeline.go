package pipeline

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"etl-process/internal/circuit"
	"etl-process/internal/event"
	"etl-process/internal/metrics"
	"etl-process/internal/retry"
	"etl-process/internal/transformer"
)

type Fetcher interface {
	Fetch(ctx context.Context, max int) ([]event.Event, func(context.Context) error, error)
}

type Loader interface {
	Load(ctx context.Context, events []event.Event) (int, error)
}

type DLQWriter interface {
	Send(ctx context.Context, e event.Event, reason string) error
}

type Pipeline struct {
	fetcher   Fetcher
	loader    Loader
	batchSize int
	backoff   retry.Strategy
	log       *slog.Logger
	metrics   *metrics.Metrics
	dlq       DLQWriter
	circuit   *circuit.Breaker
}

func New(fetcher Fetcher, loader Loader, dlq DLQWriter, batchSize int, m *metrics.Metrics) *Pipeline {
	if m == nil {
		m = metrics.New()
	}

	return &Pipeline{
		fetcher:   fetcher,
		loader:    loader,
		batchSize: batchSize,
		backoff:   retry.Default(),
		log:       slog.Default(),
		metrics:   m,
		dlq:       dlq,
		circuit:   circuit.New(5, 30*time.Second),
	}
}

func (p *Pipeline) SetCircuit(b *circuit.Breaker) {
	if b != nil {
		p.circuit = b
	}
}

func (p *Pipeline) Run(ctx context.Context) error {
	if ctx.Err() != nil {
		return nil
	}

	for {
		events, commit, err := p.fetcher.Fetch(ctx, p.batchSize)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			p.metrics.FetchErrors.Inc()
			p.log.Error("fetch error", "err", err)
			if !p.sleep(ctx, 0) {
				return nil
			}
			continue
		}

		if len(events) == 0 {
			p.log.Warn("fetched empty batch")
			if !p.sleep(ctx, 0) {
				return nil
			}
			continue
		}

		p.metrics.Fetched.Add(float64(len(events)))
		p.metrics.BatchSize.Observe(float64(len(events)))
		batchStarted := time.Now()

		valid, rejected := transformer.TransformBatch(events)
		p.metrics.Valid.Add(float64(len(valid)))
		p.metrics.Rejected.Add(float64(len(rejected)))

		for _, r := range rejected {
			p.log.Warn("rejected event", "event_id", r.Event.ID, "reason", r.Reason)
			if p.dlq != nil {
				if err := p.dlq.Send(ctx, r.Event, r.Reason); err != nil {
					p.log.Error("dlq send error", "event_id", r.Event.ID, "err", err)
				} else {
					p.metrics.DLQSent.Inc()
				}
			}
		}

		// Inner retry loop: retry the SAME batch until Load + commit succeed.
		// attempt drives exponential backoff and resets once the batch commits.
		attempt := 0
		for {
			inserted := 0
			err := p.circuit.Do(ctx, func(ctx context.Context) error {
				var loadErr error
				inserted, loadErr = p.loader.Load(ctx, valid)
				return loadErr
			})
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				if errors.Is(err, circuit.ErrOpen) {
					p.metrics.CircuitOpen.Inc()
					p.log.Warn("circuit open, backing off")
				} else {
					p.metrics.LoadErrors.Inc()
					p.log.Error("load error", "err", err)
				}
				if !p.sleep(ctx, attempt) {
					return nil
				}
				attempt++
				continue
			}

			if err := commit(ctx); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				p.metrics.CommitErrors.Inc()
				p.log.Error("commit error", "err", err)
				if !p.sleep(ctx, attempt) {
					return nil
				}
				attempt++
				continue
			}

			p.metrics.Inserted.Add(float64(inserted))
			p.metrics.BatchDuration.Observe(time.Since(batchStarted).Seconds())
			p.log.Info("batch done",
				"fetched", len(events),
				"valid", len(valid),
				"rejected", len(rejected),
				"inserted", inserted)
			break
		}
	}
}

func (p *Pipeline) sleep(ctx context.Context, attempt int) bool {
	return p.backoff.Sleep(ctx, attempt)
}

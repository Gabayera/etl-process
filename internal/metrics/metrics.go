package metrics

import "github.com/prometheus/client_golang/prometheus"

type Metrics struct {
	Registry      *prometheus.Registry
	Fetched       prometheus.Counter
	Valid         prometheus.Counter
	Rejected      prometheus.Counter
	Inserted      prometheus.Counter
	FetchErrors   prometheus.Counter
	LoadErrors    prometheus.Counter
	CommitErrors  prometheus.Counter
	BatchDuration prometheus.Histogram
	BatchSize     prometheus.Histogram
	DLQSent       prometheus.Counter
	CircuitOpen   prometheus.Counter
}

func New() *Metrics {
	registry := prometheus.NewRegistry()
	m := &Metrics{
		Registry: registry,
		Fetched: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "etl_fetched_total", Help: "Total number of events fetched from Kafka",
		}),
		Valid: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "etl_valid_total", Help: "Total number of events that passed validation",
		}),
		Rejected: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "etl_rejected_total", Help: "Total number of events rejected by the transformer",
		}),
		Inserted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "etl_inserted_total", Help: "Total number of events inserted into Postgres",
		}),
		FetchErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "etl_fetch_errors_total", Help: "Total number of fetch errors",
		}),
		LoadErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "etl_load_errors_total", Help: "Total number of load errors",
		}),
		CommitErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "etl_commit_errors_total", Help: "Total number of Kafka commit errors",
		}),
		BatchDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "etl_batch_duration_seconds",
			Help:    "Duration of one batch (fetch to commit) in seconds",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}),
		BatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "etl_batch_size",
			Help:    "Number of events in a batch",
			Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000},
		}),
		DLQSent: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "etl_dlq_sent_total",
			Help: "Total number of events sent to the dead-letter queue",
		}),
		CircuitOpen: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "etl_circuit_open_total",
			Help: "Total number of times the circuit breaker opened",
		}),
	}

	registry.MustRegister(
		m.Fetched,
		m.Valid,
		m.Rejected,
		m.Inserted,
		m.FetchErrors,
		m.LoadErrors,
		m.CommitErrors,
		m.BatchDuration,
		m.BatchSize,
		m.DLQSent,
		m.CircuitOpen,
	)
	return m
}

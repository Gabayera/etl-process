package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestNewWiresRegistry(t *testing.T) {
	m := New()
	if m == nil || m.Registry == nil {
		t.Fatal("Registry is nil")
	}
	if m.Fetched == nil || m.Valid == nil || m.Rejected == nil ||
		m.Inserted == nil || m.FetchErrors == nil ||
		m.LoadErrors == nil || m.CommitErrors == nil ||
		m.DLQSent == nil || m.CircuitOpen == nil ||
		m.BatchDuration == nil || m.BatchSize == nil {
		t.Fatal("one or more metrics is nil")
	}
}

func TestCountersStartAtZero(t *testing.T) {
	m := New()
	for name, c := range map[string]prometheus.Counter{
		"fetched":       m.Fetched,
		"valid":         m.Valid,
		"rejected":      m.Rejected,
		"inserted":      m.Inserted,
		"fetch_errors":  m.FetchErrors,
		"load_errors":   m.LoadErrors,
		"commit_errors": m.CommitErrors,
		"dlq_sent":      m.DLQSent,
		"circuit_open":  m.CircuitOpen,
	} {
		if got := testutil.ToFloat64(c); got != 0 {
			t.Fatalf("counter %s = %v, want 0", name, got)
		}
	}
}

func TestCounterIncrements(t *testing.T) {
	m := New()
	m.Fetched.Add(3)
	m.Valid.Add(2)
	m.Rejected.Add(1)
	m.Inserted.Add(2)
	m.FetchErrors.Inc()
	m.LoadErrors.Inc()
	m.CommitErrors.Inc()
	m.DLQSent.Add(2)
	m.CircuitOpen.Inc()

	cases := []struct {
		name string
		got  float64
		want float64
	}{
		{"fetched", testutil.ToFloat64(m.Fetched), 3},
		{"valid", testutil.ToFloat64(m.Valid), 2},
		{"rejected", testutil.ToFloat64(m.Rejected), 1},
		{"inserted", testutil.ToFloat64(m.Inserted), 2},
		{"fetch_errors", testutil.ToFloat64(m.FetchErrors), 1},
		{"load_errors", testutil.ToFloat64(m.LoadErrors), 1},
		{"commit_errors", testutil.ToFloat64(m.CommitErrors), 1},
		{"dlq_sent", testutil.ToFloat64(m.DLQSent), 2},
		{"circuit_open", testutil.ToFloat64(m.CircuitOpen), 1},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Fatalf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
}

func TestHistogramsAcceptObservations(t *testing.T) {
	m := New()
	m.BatchDuration.Observe(0.25)
	m.BatchDuration.Observe(1.5)
	m.BatchSize.Observe(100)
	m.BatchSize.Observe(50)
}

func TestRegistryIsIsolatedBetweenInstances(t *testing.T) {
	m1 := New()
	m2 := New()
	m1.Inserted.Add(10)
	m2.Inserted.Add(3)
	if got := testutil.ToFloat64(m1.Inserted); got != 10 {
		t.Fatalf("m1.Inserted = %v, want 10", got)
	}
	if got := testutil.ToFloat64(m2.Inserted); got != 3 {
		t.Fatalf("m2.Inserted = %v, want 3", got)
	}
}

package pipeline

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"etl-process/internal/circuit"
	"etl-process/internal/event"
	"etl-process/internal/metrics"
	"etl-process/internal/retry"
)

// --- Fakes ---

type fetchResult struct {
	events []event.Event
	err    error
}

type fakeFetcher struct {
	results    []fetchResult
	idx        int
	commitHits atomic.Int32
	onExhaust  func()
}

func (f *fakeFetcher) Fetch(ctx context.Context, max int) ([]event.Event, func(context.Context) error, error) {
	if f.idx >= len(f.results) {
		f.onExhaust()
		return nil, nil, ctx.Err()
	}
	r := f.results[f.idx]
	f.idx++
	if r.err != nil {
		return nil, nil, r.err
	}
	commit := func(ctx context.Context) error {
		f.commitHits.Add(1)
		return nil
	}
	return r.events, commit, nil
}

type fakeLoader struct {
	calls  [][]event.Event
	errSeq []error
}

func (l *fakeLoader) Load(ctx context.Context, events []event.Event) (int, error) {
	idx := len(l.calls)
	l.calls = append(l.calls, events)
	if idx < len(l.errSeq) && l.errSeq[idx] != nil {
		return 0, l.errSeq[idx]
	}
	return len(events), nil
}

type fakeDLQ struct {
	sent []dlqSend
}

type dlqSend struct {
	event  event.Event
	reason string
}

func (f *fakeDLQ) Send(ctx context.Context, e event.Event, reason string) error {
	f.sent = append(f.sent, dlqSend{event: e, reason: reason})
	return nil
}

type blockingFetcher struct{ started chan struct{} }

func (f *blockingFetcher) Fetch(ctx context.Context, max int) ([]event.Event, func(context.Context) error, error) {
	select {
	case f.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, nil, ctx.Err()
}

// --- Helpers ---

func validEvent() event.Event {
	return event.Event{
		ID:          uuid.NewString(),
		UserID:      "user-1",
		EventType:   "purchase",
		AmountCents: 1000,
		CreatedAt:   time.Now().UTC(),
	}
}

func newTestPipeline(f Fetcher, l Loader, d DLQWriter, batchSize int) (*Pipeline, *metrics.Metrics) {
	m := metrics.New()
	p := New(f, l, d, batchSize, m)
	p.backoff = retry.Strategy{Base: time.Millisecond, Max: time.Millisecond, Jitter: 0}
	p.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	// Effectively disabled for most tests
	p.circuit = circuit.New(100, time.Second)
	return p, m
}

// --- Tests ---

func TestPipelineHappyPath(t *testing.T) {
	events := []event.Event{validEvent(), validEvent(), validEvent()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	f := &fakeFetcher{results: []fetchResult{{events: events}}, onExhaust: cancel}
	l := &fakeLoader{}
	p, m := newTestPipeline(f, l, nil, 3)

	if err := p.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(l.calls) != 1 || len(l.calls[0]) != 3 {
		t.Fatalf("loader calls = %d, len = %v", len(l.calls), len(l.calls))
	}
	if f.commitHits.Load() != 1 {
		t.Fatalf("commits = %d, want 1", f.commitHits.Load())
	}
	if got := testutil.ToFloat64(m.Fetched); got != 3 {
		t.Fatalf("Fetched = %v, want 3", got)
	}
	if got := testutil.ToFloat64(m.Inserted); got != 3 {
		t.Fatalf("Inserted = %v, want 3", got)
	}
}

func TestPipelineLoadFailureRetriesSameBatch(t *testing.T) {
	events := []event.Event{validEvent(), validEvent()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	f := &fakeFetcher{results: []fetchResult{{events: events}}, onExhaust: cancel}
	l := &fakeLoader{errSeq: []error{errors.New("temporary"), nil}}
	p, m := newTestPipeline(f, l, nil, 2)

	if err := p.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(l.calls) != 2 {
		t.Fatalf("load attempts = %d, want 2 (retry)", len(l.calls))
	}
	if f.commitHits.Load() != 1 {
		t.Fatalf("commits = %d, want 1", f.commitHits.Load())
	}
	if got := testutil.ToFloat64(m.LoadErrors); got != 1 {
		t.Fatalf("LoadErrors = %v, want 1", got)
	}
}

func TestPipelineRejectedEventsStillCommit(t *testing.T) {
	good := validEvent()
	bad := validEvent()
	bad.UserID = ""
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	f := &fakeFetcher{results: []fetchResult{{events: []event.Event{good, bad}}}, onExhaust: cancel}
	l := &fakeLoader{}
	d := &fakeDLQ{}
	p, m := newTestPipeline(f, l, d, 2)

	if err := p.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(l.calls) != 1 || len(l.calls[0]) != 1 {
		t.Fatalf("expected 1 valid loaded, got %v", l.calls)
	}
	if f.commitHits.Load() != 1 {
		t.Fatalf("commits = %d, want 1", f.commitHits.Load())
	}
	if got := testutil.ToFloat64(m.Rejected); got != 1 {
		t.Fatalf("Rejected = %v, want 1", got)
	}
	// DLQ should have received the rejected event
	if len(d.sent) != 1 {
		t.Fatalf("DLQ sends = %d, want 1", len(d.sent))
	}
	if d.sent[0].event.ID != bad.ID {
		t.Fatalf("DLQ event ID mismatch: want %s got %s", bad.ID, d.sent[0].event.ID)
	}
	if d.sent[0].reason == "" {
		t.Fatal("DLQ reason is empty")
	}
	if got := testutil.ToFloat64(m.DLQSent); got != 1 {
		t.Fatalf("DLQSent = %v, want 1", got)
	}
}

func TestPipelineFetchErrorRetries(t *testing.T) {
	events := []event.Event{validEvent()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	f := &fakeFetcher{
		results: []fetchResult{
			{err: errors.New("temporary")},
			{events: events},
		},
		onExhaust: cancel,
	}
	l := &fakeLoader{}
	p, m := newTestPipeline(f, l, nil, 1)

	if err := p.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(l.calls) != 1 {
		t.Fatalf("loader calls = %d, want 1", len(l.calls))
	}
	if got := testutil.ToFloat64(m.FetchErrors); got != 1 {
		t.Fatalf("FetchErrors = %v, want 1", got)
	}
}

func TestPipelineCircuitBreakerOpens(t *testing.T) {
	events := []event.Event{validEvent(), validEvent()}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	// Always-failing loader
	boom := errors.New("postgres down")
	f := &fakeFetcher{
		results:   []fetchResult{{events: events}},
		onExhaust: func() {},
	}
	l := &fakeLoader{
		errSeq: []error{boom, boom, boom, boom, boom, boom, boom, boom},
	}
	p, m := newTestPipeline(f, l, nil, 2)
	p.circuit = circuit.New(3, 5*time.Second)

	_ = p.Run(ctx)

	// After 3 failures, circuit opens and remaining attempts are rejected fast.
	// We can't predict exact count, but LoadErrors should be ≥ 3 and CircuitOpen ≥ 1.
	if got := testutil.ToFloat64(m.LoadErrors); got < 3 {
		t.Fatalf("LoadErrors = %v, want >= 3", got)
	}
	if got := testutil.ToFloat64(m.CircuitOpen); got < 1 {
		t.Fatalf("CircuitOpen = %v, want >= 1", got)
	}
}

func TestPipelineContextCancelStops(t *testing.T) {
	started := make(chan struct{}, 1)
	f := &blockingFetcher{started: started}
	l := &fakeLoader{}
	p, _ := newTestPipeline(f, l, nil, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("fetcher did not start")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pipeline did not stop")
	}
}

func TestPipelineAlreadyCancelledContext(t *testing.T) {
	f := &blockingFetcher{started: make(chan struct{}, 1)}
	l := &fakeLoader{}
	p, _ := newTestPipeline(f, l, nil, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestPipelineRecordsMetrics(t *testing.T) {
	good := validEvent()
	bad := validEvent()
	bad.UserID = ""
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	f := &fakeFetcher{
		results: []fetchResult{
			{events: []event.Event{good, validEvent(), bad}},
			{events: []event.Event{validEvent(), validEvent()}},
		},
		onExhaust: cancel,
	}
	l := &fakeLoader{}
	d := &fakeDLQ{}
	p, m := newTestPipeline(f, l, d, 3)

	if err := p.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := testutil.ToFloat64(m.Fetched); got != 5 {
		t.Fatalf("Fetched = %v, want 5", got)
	}
	if got := testutil.ToFloat64(m.Valid); got != 4 {
		t.Fatalf("Valid = %v, want 4", got)
	}
	if got := testutil.ToFloat64(m.Rejected); got != 1 {
		t.Fatalf("Rejected = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.Inserted); got != 4 {
		t.Fatalf("Inserted = %v, want 4", got)
	}
	if got := testutil.ToFloat64(m.DLQSent); got != 1 {
		t.Fatalf("DLQSent = %v, want 1", got)
	}
}

package circuit

import (
	"context"
	"errors"
	"testing"
	"time"
)

// fakeClock lets tests advance time without sleeping.
type fakeClock struct {
	now time.Time
}

func (c *fakeClock) Now() time.Time          { return c.now }
func (c *fakeClock) Advance(d time.Duration) { c.now = c.now.Add(d) }

func newTestBreaker(threshold int, timeout time.Duration) (*Breaker, *fakeClock) {
	clk := &fakeClock{now: time.Unix(1000, 0)}
	b := New(threshold, timeout)
	b.clock = clk.Now
	return b, clk
}

func TestClosedAllowsCalls(t *testing.T) {
	b, _ := newTestBreaker(3, time.Second)
	called := 0
	err := b.Do(context.Background(), func(ctx context.Context) error {
		called++
		return nil
	})
	if err != nil {
		t.Fatalf("Do returned %v, want nil", err)
	}
	if called != 1 {
		t.Fatalf("fn called %d times, want 1", called)
	}
	if b.State() != StateClosed {
		t.Fatalf("state = %v, want closed", b.State())
	}
}

func TestOpensAfterThreshold(t *testing.T) {
	b, _ := newTestBreaker(3, time.Second)
	boom := errors.New("boom")

	for i := 0; i < 3; i++ {
		_ = b.Do(context.Background(), func(ctx context.Context) error { return boom })
	}
	if b.State() != StateOpen {
		t.Fatalf("state = %v, want open after 3 failures", b.State())
	}

	// Next call should fail fast with ErrOpen, fn not invoked.
	called := false
	err := b.Do(context.Background(), func(ctx context.Context) error {
		called = true
		return nil
	})
	if !errors.Is(err, ErrOpen) {
		t.Fatalf("err = %v, want ErrOpen", err)
	}
	if called {
		t.Fatal("fn was called while circuit open")
	}
}

func TestNotOpenedIfFailuresBelowThreshold(t *testing.T) {
	b, _ := newTestBreaker(5, time.Second)
	boom := errors.New("boom")
	for i := 0; i < 4; i++ {
		_ = b.Do(context.Background(), func(ctx context.Context) error { return boom })
	}
	if b.State() != StateClosed {
		t.Fatalf("state = %v, want closed (only 4 failures)", b.State())
	}
}

func TestHalfOpenAfterTimeout(t *testing.T) {
	b, clk := newTestBreaker(2, 30*time.Second)
	boom := errors.New("boom")
	// trip the breaker
	for i := 0; i < 2; i++ {
		_ = b.Do(context.Background(), func(ctx context.Context) error { return boom })
	}
	if b.State() != StateOpen {
		t.Fatalf("state = %v, want open", b.State())
	}
	// advance past timeout
	clk.Advance(31 * time.Second)
	// next call should transition to half-open and run fn
	called := false
	err := b.Do(context.Background(), func(ctx context.Context) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("Do returned %v, want nil", err)
	}
	if !called {
		t.Fatal("fn not called after timeout")
	}
	if b.State() != StateClosed {
		t.Fatalf("state = %v, want closed after successful half-open call", b.State())
	}
}

func TestHalfOpenFailureReopens(t *testing.T) {
	b, clk := newTestBreaker(2, 30*time.Second)
	boom := errors.New("boom")
	for i := 0; i < 2; i++ {
		_ = b.Do(context.Background(), func(ctx context.Context) error { return boom })
	}
	clk.Advance(31 * time.Second)
	// half-open call fails
	_ = b.Do(context.Background(), func(ctx context.Context) error { return boom })
	if b.State() != StateOpen {
		t.Fatalf("state = %v, want open after half-open failure", b.State())
	}
	// immediately after reopen, call should still be rejected
	err := b.Do(context.Background(), func(ctx context.Context) error { return nil })
	if !errors.Is(err, ErrOpen) {
		t.Fatalf("err = %v, want ErrOpen immediately after reopen", err)
	}
}

func TestSuccessResetsFailureCount(t *testing.T) {
	b, _ := newTestBreaker(3, time.Second)
	boom := errors.New("boom")
	// 2 failures, then success, then 2 failures — total 4 failures but not consecutive
	for i := 0; i < 2; i++ {
		_ = b.Do(context.Background(), func(ctx context.Context) error { return boom })
	}
	_ = b.Do(context.Background(), func(ctx context.Context) error { return nil })
	for i := 0; i < 2; i++ {
		_ = b.Do(context.Background(), func(ctx context.Context) error { return boom })
	}
	// Should still be closed because success reset the counter
	if b.State() != StateClosed {
		t.Fatalf("state = %v, want closed (success should reset failure count)", b.State())
	}
}

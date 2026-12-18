package retry

import (
	"context"
	"math/rand"
	"testing"
	"time"
)

func TestDelayExponential(t *testing.T) {
	s := Strategy{Base: 100 * time.Millisecond, Max: 10 * time.Second, Jitter: 0}
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 100 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		{3, 800 * time.Millisecond},
		{4, 1600 * time.Millisecond},
	}
	for _, c := range cases {
		if got := s.Delay(c.attempt); got != c.want {
			t.Fatalf("Delay(%d) = %v, want %v", c.attempt, got, c.want)
		}
	}
}

func TestDelayCappedAtMax(t *testing.T) {
	s := Strategy{Base: time.Second, Max: 5 * time.Second, Jitter: 0}
	// attempt 10 would be 1024s without cap
	if got := s.Delay(10); got != 5*time.Second {
		t.Fatalf("Delay(10) = %v, want %v", got, 5*time.Second)
	}
}

func TestDelayJitterInRange(t *testing.T) {
	r := rand.New(rand.NewSource(42))
	s := Strategy{Base: 100 * time.Millisecond, Max: time.Second, Jitter: 0.3, rand: r}
	// With 30% jitter, delay for attempt 0 should be in [70ms, 130ms]
	for i := 0; i < 100; i++ {
		d := s.Delay(0)
		if d < 70*time.Millisecond || d > 130*time.Millisecond {
			t.Fatalf("Delay(0) = %v, out of [70ms, 130ms]", d)
		}
	}
}

func TestSleepReturnsTrueAfterDelay(t *testing.T) {
	s := Strategy{Base: 5 * time.Millisecond, Max: 5 * time.Millisecond, Jitter: 0}
	start := time.Now()
	ok := s.Sleep(context.Background(), 0)
	elapsed := time.Since(start)
	if !ok {
		t.Fatal("Sleep returned false for live context")
	}
	if elapsed < 5*time.Millisecond {
		t.Fatalf("Sleep returned too fast: %v", elapsed)
	}
}

func TestSleepReturnsFalseWhenCancelled(t *testing.T) {
	s := Strategy{Base: 5 * time.Second, Max: 5 * time.Second, Jitter: 0}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	ok := s.Sleep(ctx, 0)
	if ok {
		t.Fatal("Sleep returned true for cancelled context")
	}
	if time.Since(start) > time.Second {
		t.Fatalf("Sleep took %v, expected fast cancel", time.Since(start))
	}
}

func TestDefaultHasSensibleValues(t *testing.T) {
	d := Default()
	if d.Base <= 0 || d.Max <= d.Base || d.Jitter < 0 || d.Jitter > 1 {
		t.Fatalf("Default() looks wrong: %+v", d)
	}
}

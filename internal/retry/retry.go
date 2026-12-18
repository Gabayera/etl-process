package retry

import (
	"context"
	"math"
	"math/rand"
	"time"
)

type Strategy struct {
	Base   time.Duration
	Max    time.Duration
	Jitter float64
	rand   *rand.Rand
}

func Default() Strategy {
	return Strategy{
		Base:   500 * time.Millisecond,
		Max:    30 * time.Second,
		Jitter: 0.3,
		rand:   rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (s Strategy) Delay(attempt int) time.Duration {
	if attempt > 30 {
		attempt = 30
	}

	exponential := time.Duration(float64(s.Base) * math.Pow(2, float64(attempt)))
	if exponential > s.Max {
		exponential = s.Max
	}

	if s.Jitter == 0 {
		return exponential
	}

	random := rand.Float64
	if s.rand != nil {
		random = s.rand.Float64
	}
	factor := 1 + (random()*2-1)*s.Jitter

	return time.Duration(float64(exponential) * factor)
}

func (s Strategy) Sleep(ctx context.Context, attempt int) bool {
	timer := time.NewTimer(s.Delay(attempt))
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

package circuit

import (
	"context"
	"errors"
	"time"
)

var ErrOpen = errors.New("circuit breaker is open")

type State int

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

type Breaker struct {
	threshold int
	timeout   time.Duration
	clock     func() time.Time

	failures int
	state    State
	openedAt time.Time
}

func New(threshold int, timeout time.Duration) *Breaker {
	return &Breaker{
		threshold: threshold,
		timeout:   timeout,
		clock:     time.Now,
		failures:  0,
		state:     StateClosed,
		openedAt:  time.Time{},
	}
}

func (b *Breaker) State() State {
	return b.state
}

func (b *Breaker) Do(ctx context.Context, fn func(context.Context) error) error {
	switch b.state {
	case StateClosed:
		err := fn(ctx)
		if err == nil {
			b.failures = 0
			return nil
		}

		b.failures++
		if b.failures >= b.threshold {
			b.state = StateOpen
			b.openedAt = b.clock()
		}
		return err

	case StateOpen:
		if b.clock().Sub(b.openedAt) < b.timeout {
			return ErrOpen
		}

		b.state = StateHalfOpen
		fallthrough

	case StateHalfOpen:
		err := fn(ctx)
		if err == nil {
			b.state = StateClosed
			b.failures = 0
			return nil
		}

		b.state = StateOpen
		b.failures = 0
		b.openedAt = b.clock()
		return err
	}

	return nil
}

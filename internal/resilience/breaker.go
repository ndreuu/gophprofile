package resilience

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"time"

	"github.com/sony/gobreaker/v2"
)

var (
	ErrUnavailable = errors.New("dependency circuit is open")
	ErrAbandoned   = errors.New("dependency operation was abandoned")
)

const Cooldown = 10 * time.Second

type Breaker struct {
	gate *gobreaker.TwoStepCircuitBreaker[struct{}]
}

func New(name string, failed func(error) bool) *Breaker {
	return newBreaker(name, Cooldown, failed)
}

func newBreaker(name string, cooldown time.Duration, failed func(error) bool) *Breaker {
	return &Breaker{gate: gobreaker.NewTwoStepCircuitBreaker[struct{}](gobreaker.Settings{
		Name:        name,
		MaxRequests: 1,
		Timeout:     cooldown,
		ReadyToTrip: func(counts gobreaker.Counts) bool { return counts.ConsecutiveFailures >= 5 },
		IsExcluded: func(err error) bool {
			return errors.Is(err, context.Canceled) || errors.Is(err, ErrAbandoned)
		},
		IsSuccessful: func(err error) bool {
			return err == nil || !failed(err)
		},
		OnStateChange: func(name string, from, to gobreaker.State) {
			slog.Info("dependency circuit changed", "dependency", name, "from", from.String(), "to", to.String())
		},
	})}
}

func (b *Breaker) Start() (func(error), error) {
	if b == nil {
		return func(error) {}, nil
	}
	done, err := b.gate.Allow()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", b.gate.Name(), ErrUnavailable)
	}
	return done, nil
}

func NetworkFailure(err error) bool {
	var networkError net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) || errors.As(err, &networkError)
}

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

var ErrUnavailable = errors.New("dependency circuit is open")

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
		IsExcluded:  func(err error) bool { return errors.Is(err, context.Canceled) },
		IsSuccessful: func(err error) bool {
			return err == nil || !failed(err)
		},
		OnStateChange: func(name string, from, to gobreaker.State) {
			slog.Info("dependency circuit changed", "dependency", name, "from", from.String(), "to", to.String())
		},
	})}
}

// Start records the outcome when the returned function runs.
func (b *Breaker) Start(outcome *error) (finish func(), err error) {
	if b == nil {
		return func() {}, nil
	}
	done, err := b.gate.Allow()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", b.gate.Name(), ErrUnavailable)
	}
	return func() { done(*outcome) }, nil
}

func NetworkFailure(err error) bool {
	var networkError net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) || errors.As(err, &networkError)
}

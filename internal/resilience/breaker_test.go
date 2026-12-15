package resilience

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

func TestBreakerOpensAndAllowsOneRecoveryProbe(t *testing.T) {
	cooldown := 20 * time.Millisecond
	breaker := newBreaker("test", cooldown, NetworkFailure)
	record := func(result error) {
		t.Helper()
		finish, err := breaker.Start(&result)
		if err != nil {
			t.Fatal(err)
		}
		finish()
	}
	for range 4 {
		record(io.ErrUnexpectedEOF)
	}
	record(context.Canceled)
	record(io.ErrUnexpectedEOF)
	var successful error
	if _, err := breaker.Start(&successful); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("open circuit returned %v", err)
	}

	time.Sleep(cooldown)
	finish, err := breaker.Start(&successful)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := breaker.Start(&successful); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("second recovery probe returned %v", err)
	}
	finish()
	record(nil)
}

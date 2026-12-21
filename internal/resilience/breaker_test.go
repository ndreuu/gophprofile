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
		finish, err := breaker.Start()
		if err != nil {
			t.Fatal(err)
		}
		finish(result)
	}
	for range 4 {
		record(io.ErrUnexpectedEOF)
	}
	record(context.Canceled)
	record(io.ErrUnexpectedEOF)
	if _, err := breaker.Start(); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("open circuit returned %v", err)
	}

	time.Sleep(cooldown)
	record(ErrAbandoned)
	finish, err := breaker.Start()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := breaker.Start(); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("second recovery probe returned %v", err)
	}
	finish(nil)
	record(nil)
}

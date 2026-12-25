package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestIsTransientDBError(t *testing.T) {
	for _, msg := range []string{
		"dial tcp 127.0.0.1:5432: connect: connection refused",
		"read tcp: connection reset by peer",
		"driver: bad connection",
		"context deadline exceeded",
	} {
		if !IsTransientDBError(errors.New(msg)) {
			t.Fatalf("expected transient: %s", msg)
		}
	}
	for _, msg := range []string{
		"pq: duplicate key value violates unique constraint",
		"pq: invalid input syntax for type json",
	} {
		if IsTransientDBError(errors.New(msg)) {
			t.Fatalf("expected non-transient: %s", msg)
		}
	}
}

func TestRetryTransientSucceeds(t *testing.T) {
	attempts := 0
	err := RetryTransient(context.Background(), 5, time.Millisecond, func() error {
		attempts++
		if attempts < 3 {
			return errors.New("connection refused")
		}
		return nil
	})
	if err != nil || attempts != 3 {
		t.Fatalf("unexpected result err=%v attempts=%d", err, attempts)
	}
}

func TestRetryTransientStopsOnNonTransientAndDeadline(t *testing.T) {
	attempts := 0
	permanent := errors.New("pq: duplicate key value violates unique constraint")
	err := RetryTransient(context.Background(), 5, time.Millisecond, func() error {
		attempts++
		return permanent
	})
	if !errors.Is(err, permanent) || attempts != 1 {
		t.Fatalf("non-transient should not retry: err=%v attempts=%d", err, attempts)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	attempts = 0
	err = RetryTransient(ctx, 0, 5*time.Millisecond, func() error {
		attempts++
		return errors.New("connection refused")
	})
	if err == nil || attempts < 1 {
		t.Fatalf("expected deadline abort, got err=%v attempts=%d", err, attempts)
	}
}

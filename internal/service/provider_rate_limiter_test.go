package service

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestProviderRateLimiterSpacesCalls(t *testing.T) {
	limiter := NewProviderRateLimiter(map[string]time.Duration{"provider": 40 * time.Millisecond})
	first, err := limiter.Acquire(context.Background(), "provider")
	if err != nil {
		t.Fatal(err)
	}
	first()
	started := time.Now()
	second, err := limiter.Acquire(context.Background(), "provider")
	if err != nil {
		t.Fatal(err)
	}
	second()
	if time.Since(started) < 30*time.Millisecond {
		t.Fatal("provider calls were not rate limited")
	}
}

func TestProviderRateLimiterCancellation(t *testing.T) {
	limiter := NewProviderRateLimiter(nil)
	for range providerMaxConcurrentCalls {
		release, err := limiter.Acquire(context.Background(), "provider")
		if err != nil {
			t.Fatal(err)
		}
		defer release()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := limiter.Acquire(ctx, "provider")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Acquire() error=%v; want context deadline", err)
	}
}

func TestProviderRateLimiterBacksOffAfterRateLimit(t *testing.T) {
	limiter := NewProviderRateLimiter(map[string]time.Duration{"provider": 20 * time.Millisecond})
	release, err := limiter.Acquire(context.Background(), "provider")
	if err != nil {
		t.Fatal(err)
	}
	release()
	limiter.Backoff("provider")
	started := time.Now()
	release, err = limiter.Acquire(context.Background(), "provider")
	if err != nil {
		t.Fatal(err)
	}
	release()
	if time.Since(started) < 30*time.Millisecond {
		t.Fatal("provider rate limit was not reduced after backoff")
	}
}

func TestProviderRateLimiterDoesNotReserveUnusableSlots(t *testing.T) {
	limiter := NewProviderRateLimiter(map[string]time.Duration{"provider": 100 * time.Millisecond})
	for range 6 {
		limiter.Backoff("provider")
	}
	before := limiter.provider("provider").next
	for range 2 * providerMaxConcurrentCalls { // More than the semaphore holds, so leaks would show too.
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		_, err := limiter.Acquire(ctx, "provider")
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Acquire() error=%v; want context deadline", err)
		}
	}
	if after := limiter.provider("provider").next; !after.Equal(before) {
		t.Fatalf("timed out calls moved the next slot by %s", after.Sub(before))
	}
}

func TestProviderRateLimiterReturnsToNoPacing(t *testing.T) {
	limiter := NewProviderRateLimiter(map[string]time.Duration{"provider": 0})
	limiter.Backoff("provider")
	for range 50 {
		limiter.ObserveSuccess("provider")
	}
	if interval := limiter.provider("provider").interval; interval != 0 {
		t.Fatalf("interval after recovery=%s; want 0", interval)
	}
}

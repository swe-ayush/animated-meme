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
	_, err = limiter.Acquire(ctx, "provider")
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

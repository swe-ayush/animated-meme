package service

import (
	"context"
	"errors"
	"sync"
	"time"
)

const providerMaxConcurrentCalls = 32

type providerLimit struct {
	mu           sync.Mutex
	next         time.Time
	semaphore    chan struct{}
	baseInterval time.Duration
	interval     time.Duration
}

type ProviderRateLimiter struct {
	mu        sync.Mutex
	limits    map[string]time.Duration
	providers map[string]*providerLimit
}

func NewProviderRateLimiter(limits map[string]time.Duration) *ProviderRateLimiter {
	copyOfLimits := make(map[string]time.Duration, len(limits))
	for name, interval := range limits {
		if interval > 0 {
			copyOfLimits[name] = interval
		}
	}
	return &ProviderRateLimiter{limits: copyOfLimits, providers: make(map[string]*providerLimit)}
}

func (l *ProviderRateLimiter) Acquire(ctx context.Context, providerName string) (func(), error) {
	if providerName == "" {
		return nil, errors.New("provider name is required")
	}
	limit := l.provider(providerName)
	select {
	case limit.semaphore <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	limit.mu.Lock()
	startAt := time.Now()
	if limit.next.After(startAt) {
		startAt = limit.next
	}
	// Never reserve a slot the caller cannot use. Abandoned slots would push next further
	// away on every timeout and lock the provider out long after it has recovered.
	if deadline, ok := ctx.Deadline(); ok && startAt.After(deadline) {
		limit.mu.Unlock()
		<-limit.semaphore
		return nil, context.DeadlineExceeded
	}
	limit.next = startAt.Add(limit.interval)
	limit.mu.Unlock()
	wait := time.Until(startAt)
	if wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			<-limit.semaphore
			return nil, ctx.Err()
		}
	}
	return func() { <-limit.semaphore }, nil
}

func (l *ProviderRateLimiter) Backoff(providerName string) {
	limit := l.provider(providerName)
	limit.mu.Lock()
	defer limit.mu.Unlock()
	if limit.interval == 0 {
		limit.interval = 100 * time.Millisecond
	}
	limit.interval *= 2
	if limit.interval > 5*time.Second {
		limit.interval = 5 * time.Second
	}
	minimumNext := time.Now().Add(limit.interval)
	if limit.next.Before(minimumNext) {
		limit.next = minimumNext
	}
}

func (l *ProviderRateLimiter) ObserveSuccess(providerName string) {
	limit := l.provider(providerName)
	limit.mu.Lock()
	defer limit.mu.Unlock()
	if limit.interval > limit.baseInterval {
		limit.interval = limit.interval * 3 / 4
		// The millisecond cutoff lets an unpaced provider (base interval 0) return to zero.
		if limit.interval < max(limit.baseInterval, time.Millisecond) {
			limit.interval = limit.baseInterval
		}
	}
}

func (l *ProviderRateLimiter) provider(providerName string) *providerLimit {
	l.mu.Lock()
	defer l.mu.Unlock()
	limit := l.providers[providerName]
	if limit == nil {
		interval := l.limits[providerName]
		limit = &providerLimit{semaphore: make(chan struct{}, providerMaxConcurrentCalls), baseInterval: interval, interval: interval}
		l.providers[providerName] = limit
	}
	return limit
}

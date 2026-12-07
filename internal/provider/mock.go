package provider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	OutcomeSuccess      = "SUCCESS"
	OutcomeFailed       = "FAILED"
	OutcomeUnknown      = "UNKNOWN"
	OutcomeTimeout      = "TIMEOUT"
	OutcomeRateLimited  = "RATE_LIMITED"
	OutcomeLostResponse = "LOST_RESPONSE"
	OutcomeNotFound     = "NOT_FOUND"
)

var ErrRateLimited = errors.New("provider rate limit exceeded (HTTP 429)")
var ErrResponseLost = errors.New("provider completed payment but response was lost")

type MockBehavior struct {
	PaymentOutcome string
	StatusOutcome  string
	Latency        time.Duration
}

type mockAdapter struct {
	providerName    string
	referencePrefix string
	behavior        MockBehavior
	results         sync.Map
}

func newMockAdapter(name, prefix string, behaviors []MockBehavior) *mockAdapter {
	behavior := MockBehavior{PaymentOutcome: OutcomeSuccess}
	if len(behaviors) > 0 {
		if behaviors[0].PaymentOutcome != "" {
			behavior.PaymentOutcome = strings.ToUpper(behaviors[0].PaymentOutcome)
		}
		if behaviors[0].StatusOutcome != "" {
			behavior.StatusOutcome = strings.ToUpper(behaviors[0].StatusOutcome)
		}
		behavior.Latency = behaviors[0].Latency
	}
	return &mockAdapter{providerName: name, referencePrefix: prefix, behavior: behavior}
}

func (m *mockAdapter) Name() string { return m.providerName }

func (m *mockAdapter) Pay(ctx context.Context, request PaymentRequest) (*PaymentResponse, error) {
	if m.behavior.Latency > 0 {
		timer := time.NewTimer(m.behavior.Latency)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	if m.behavior.PaymentOutcome == OutcomeTimeout {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if m.behavior.PaymentOutcome == OutcomeRateLimited {
		return nil, ErrRateLimited
	}
	reference := fmt.Sprintf("%s%s", m.referencePrefix, request.IdempotencyKey)
	if m.behavior.PaymentOutcome == OutcomeLostResponse {
		m.results.Store(request.IdempotencyKey, OutcomeSuccess)
		return nil, ErrResponseLost
	}
	m.results.Store(request.IdempotencyKey, m.behavior.PaymentOutcome)
	return &PaymentResponse{ProviderReferenceID: reference, Status: m.behavior.PaymentOutcome}, nil
}

func (m *mockAdapter) Status(ctx context.Context, referenceID, idempotencyKey string) (*PaymentResponse, error) {
	if m.behavior.Latency > 0 {
		timer := time.NewTimer(m.behavior.Latency)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	if m.behavior.StatusOutcome == OutcomeTimeout {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if m.behavior.StatusOutcome == OutcomeRateLimited {
		return nil, ErrRateLimited
	}
	if referenceID == "" {
		referenceID = m.referencePrefix + idempotencyKey
	}
	status := m.behavior.StatusOutcome
	if status == "" {
		if value, ok := m.results.Load(idempotencyKey); ok {
			status = value.(string)
		} else {
			status = OutcomeNotFound
		}
	}
	return &PaymentResponse{ProviderReferenceID: referenceID, Status: status}, nil
}

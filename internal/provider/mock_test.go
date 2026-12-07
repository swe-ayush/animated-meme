package provider

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMockProviderPaymentOutcomes(t *testing.T) {
	cases := []struct {
		name, outcome string
		wantErr       error
	}{{"success", OutcomeSuccess, nil}, {"failure", OutcomeFailed, nil}, {"unknown", OutcomeUnknown, nil}, {"rate limit", OutcomeRateLimited, ErrRateLimited}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			adapter := NewMockRazorpay(MockBehavior{PaymentOutcome: tc.outcome})
			response, err := adapter.Pay(context.Background(), PaymentRequest{IdempotencyKey: "stable-key"})
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Pay() error=%v; want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if response.Status != tc.outcome {
				t.Fatalf("status=%q; want %q", response.Status, tc.outcome)
			}
			if response.ProviderReferenceID != "rzp_stable-key" {
				t.Fatalf("provider reference=%q", response.ProviderReferenceID)
			}
		})
	}
}

func TestMockProviderTimeoutHonorsContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := NewMockStripe(MockBehavior{PaymentOutcome: OutcomeTimeout}).Pay(ctx, PaymentRequest{IdempotencyKey: "key"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Pay() error=%v; want deadline exceeded", err)
	}
}

func TestMockProviderReconciliationOutcome(t *testing.T) {
	adapter := NewMockStripe(MockBehavior{PaymentOutcome: OutcomeTimeout, StatusOutcome: OutcomeSuccess})
	result, err := adapter.Status(context.Background(), "", "payment-id")
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != OutcomeSuccess || result.ProviderReferenceID != "stripe_payment-id" {
		t.Fatalf("unexpected status response: %+v", result)
	}
}

func TestMockProviderCanRecoverAChargeWithLostResponse(t *testing.T) {
	adapter := NewMockRazorpay(MockBehavior{PaymentOutcome: OutcomeLostResponse})
	request := PaymentRequest{IdempotencyKey: "payment-123"}
	if _, err := adapter.Pay(context.Background(), request); !errors.Is(err, ErrResponseLost) {
		t.Fatalf("Pay() error=%v; want lost response", err)
	}
	result, err := adapter.Status(context.Background(), "", "payment-123")
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != OutcomeSuccess {
		t.Fatalf("Status()=%q; want success", result.Status)
	}
}

func TestMockProviderReportsNoMatchingAttempt(t *testing.T) {
	adapter := NewMockStripe()
	result, err := adapter.Status(context.Background(), "", "not-started")
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != OutcomeNotFound {
		t.Fatalf("Status()=%q; want not found", result.Status)
	}
}

package provider

import "context"

type PaymentRequest struct {
	PaymentID      string
	IdempotencyKey string
	Amount         int64
	Currency       string
}

type PaymentResponse struct {
	ProviderReferenceID string
	Status              string
	ErrorMessage        string
}

type Provider interface {
	Name() string
	Pay(ctx context.Context, request PaymentRequest) (*PaymentResponse, error)
}

type StatusChecker interface {
	Status(ctx context.Context, providerReferenceID, idempotencyKey string) (*PaymentResponse, error)
}

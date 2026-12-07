package service

import (
	"context"

	"payment-orch/internal/provider"
)

type ProviderExecutionService interface {
	Execute(
		ctx context.Context,
		providerName string,
		request provider.PaymentRequest,
	) (*provider.PaymentResponse, error)
}

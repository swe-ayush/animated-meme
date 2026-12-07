package service

import (
	"context"
	"errors"

	"payment-orch/internal/provider"
)

type providerExecutionService struct {
	providers map[string]provider.Provider
}

func NewProviderExecutionService(
	providers []provider.Provider,
) ProviderExecutionService {

	providerMap := make(map[string]provider.Provider)

	for _, p := range providers {
		providerMap[p.Name()] = p
	}

	return &providerExecutionService{
		providers: providerMap,
	}
}

func (s *providerExecutionService) Execute(
	ctx context.Context,
	providerName string,
	request provider.PaymentRequest,
) (*provider.PaymentResponse, error) {

	selectedProvider, exists := s.providers[providerName]
	if !exists {
		return nil, errors.New("provider not registered")
	}

	return selectedProvider.Pay(ctx, request)
}

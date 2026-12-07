package service

import (
	"errors"
	"math/rand"

	"payment-orch/internal/domain"
)

type ProviderRoutingService interface {
	SelectProvider(providers []domain.Provider) (*domain.Provider, error)
}

type providerRoutingService struct{}

func NewProviderRoutingService() ProviderRoutingService {
	return &providerRoutingService{}
}

func (s *providerRoutingService) SelectProvider(
	providers []domain.Provider,
) (*domain.Provider, error) {

	var eligible []domain.Provider
	totalWeight := 0

	for _, p := range providers {
		if p.Status == domain.ProviderActive && p.RoutingWeight > 0 {
			eligible = append(eligible, p)
			totalWeight += p.RoutingWeight
		}
	}

	if totalWeight == 0 {
		return nil, errors.New("no eligible provider available")
	}

	randomWeight := rand.Intn(totalWeight)

	for i := range eligible {
		randomWeight -= eligible[i].RoutingWeight

		if randomWeight < 0 {
			return &eligible[i], nil
		}
	}

	return nil, errors.New("provider selection failed")
}

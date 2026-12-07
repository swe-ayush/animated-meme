package repository

import (
	"context"

	"payment-orch/internal/domain"
)

type ProviderRepository interface {
	GetByID(ctx context.Context, providerID string) (*domain.Provider, error)
	GetActiveProviders(ctx context.Context) ([]domain.Provider, error)
}

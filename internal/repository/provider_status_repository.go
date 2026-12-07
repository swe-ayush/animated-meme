package repository

import (
	"context"
	"payment-orch/internal/domain"
)

type ProviderStatusRepository interface {
	UpdateRoutingMetrics(ctx context.Context, providerID string, metrics domain.ProviderRoutingMetrics) error
}

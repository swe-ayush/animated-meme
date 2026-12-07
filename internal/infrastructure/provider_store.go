package infrastructure

import (
	"context"
	"database/sql"

	"payment-orch/internal/domain"
	"payment-orch/internal/repository"
)

type ProviderStore struct{ DB *sql.DB }

var _ repository.ProviderRepository = (*ProviderStore)(nil)
var _ repository.ProviderStatusRepository = (*ProviderStore)(nil)

func (s *ProviderStore) SeedMockProviders(ctx context.Context) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, p := range []struct{ id, name string }{{"00000000-0000-4000-8000-000000000001", "RAZORPAY"}, {"00000000-0000-4000-8000-000000000002", "STRIPE"}} {
		if _, err := tx.ExecContext(ctx, `INSERT INTO providers(id,name,status,routing_weight) VALUES($1,$2,'ACTIVE',50) ON CONFLICT(name) DO NOTHING`, p.id, p.name); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO provider_status(provider_id,name,last_active) SELECT id,name,NOW() FROM providers ON CONFLICT(provider_id) DO UPDATE SET name=EXCLUDED.name,updated_at=NOW()`); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *ProviderStore) RoutingWeights(ctx context.Context) (map[string]int, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT id::text,routing_weight FROM providers WHERE status='ACTIVE' AND routing_weight>0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	weights := make(map[string]int)
	for rows.Next() {
		var id string
		var weight int
		if err := rows.Scan(&id, &weight); err != nil {
			return nil, err
		}
		weights[id] = weight
	}
	return weights, rows.Err()
}

func (s *ProviderStore) GetByID(ctx context.Context, id string) (*domain.Provider, error) {
	provider := new(domain.Provider)
	err := s.DB.QueryRowContext(ctx, `SELECT id::text,name,status,routing_weight FROM providers WHERE id=$1`, id).Scan(&provider.ID, &provider.Name, &provider.Status, &provider.RoutingWeight)
	if err != nil {
		return nil, err
	}
	return provider, nil
}

func (s *ProviderStore) GetActiveProviders(ctx context.Context) ([]domain.Provider, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT id::text,name,status,routing_weight FROM providers WHERE status='ACTIVE'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	providers := make([]domain.Provider, 0)
	for rows.Next() {
		var provider domain.Provider
		if err := rows.Scan(&provider.ID, &provider.Name, &provider.Status, &provider.RoutingWeight); err != nil {
			return nil, err
		}
		providers = append(providers, provider)
	}
	return providers, rows.Err()
}

func (s *ProviderStore) UpdateRoutingMetrics(ctx context.Context, providerID string, metrics domain.ProviderRoutingMetrics) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE provider_status SET success_rate=$2,error_rate=$3,last_active=NOW(),updated_at=NOW() WHERE provider_id=$1`, providerID, metrics.SuccessRate, metrics.ErrorRate)
	return err
}

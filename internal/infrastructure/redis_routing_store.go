package infrastructure

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"payment-orch/internal/domain"
	"time"
)

type RedisRoutingStore struct{ Address string }

func (r RedisRoutingStore) TryIdempotencyFastPath(ctx context.Context, merchantID, idempotencyKey string) (bool, error) {
	identity := sha256.Sum256([]byte(merchantID + "\x00" + idempotencyKey))
	return RedisSetNX(ctx, r.Address, "payment:idem:"+hex.EncodeToString(identity[:]), "1", 30*time.Second)
}

func (r RedisRoutingStore) RoutingWeights(ctx context.Context, fallback map[string]int) (map[string]int, error) {
	return RedisRoutingWeights(ctx, r.Address, fallback)
}

func (r RedisRoutingStore) RecordOutcome(ctx context.Context, paymentID, providerID, outcome string) error {
	return RedisRecordOutcome(ctx, r.Address, providerID, outcome)
}

func (r RedisRoutingStore) AggregateOutcomes(ctx context.Context, limit int) error {
	return RedisAggregateOutcomes(ctx, r.Address, limit)
}

func (r RedisRoutingStore) ProviderMetrics(ctx context.Context) (map[string]domain.ProviderRoutingMetrics, error) {
	return RedisProviderMetrics(ctx, r.Address)
}

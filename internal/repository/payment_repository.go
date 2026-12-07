package repository

import (
	"context"
	"errors"
	"payment-orch/internal/domain"
)

var ErrIdempotencyConflict = errors.New("idempotency key reused with different payment details")

type PaymentRepository interface {
	CreateOrGet(ctx context.Context, payment *domain.Payment) (*domain.Payment, bool, error)
	GetByIdempotency(ctx context.Context, merchantID, idempotencyKey string) (*domain.Payment, error)
	Get(ctx context.Context, paymentID string) (*domain.Payment, error)
	StartProviderAttempt(ctx context.Context, paymentID, providerID string) error
	Resolve(ctx context.Context, paymentID string, status domain.PaymentStatus, providerReferenceID string) error
	CaptureAndPost(ctx context.Context, paymentID, providerReferenceID string) error
	ClaimReconciliation(ctx context.Context, limit int) ([]domain.ReconciliationJob, error)
	RetryReconciliation(ctx context.Context, job domain.ReconciliationJob) error
	UpdateProviderAttempt(ctx context.Context, paymentID, status, providerReferenceID string) error
}

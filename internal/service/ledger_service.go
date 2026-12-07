package service

import (
	"context"
	"errors"

	"payment-orch/internal/domain"
)

type capturedPaymentRepository interface {
	CaptureAndPost(ctx context.Context, paymentID, providerReferenceID string) error
}

type LedgerService struct{ payments capturedPaymentRepository }

func NewLedgerService(payments capturedPaymentRepository) *LedgerService {
	return &LedgerService{payments: payments}
}

func (s *LedgerService) PostCapturedPayment(ctx context.Context, payment *domain.Payment) error {
	if payment == nil {
		return errors.New("payment cannot be nil")
	}
	if payment.Status != domain.PaymentCaptured {
		return errors.New("ledger can only be posted for captured payments")
	}
	if payment.Amount <= 0 {
		return errors.New("payment amount must be positive")
	}
	return s.payments.CaptureAndPost(ctx, payment.ID, payment.ProviderReferenceID)
}

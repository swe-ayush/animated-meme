package service

import (
	"context"

	"payment-orch/internal/domain"
)

type PaymentService interface {
	CreatePayment(ctx context.Context, payment *domain.Payment) (*domain.Payment, error)

	GetPayment(
		ctx context.Context,
		paymentID string,
	) (*domain.Payment, error)
}

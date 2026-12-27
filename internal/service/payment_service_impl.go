package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"payment-orch/internal/domain"
	"payment-orch/internal/provider"
	"payment-orch/internal/repository"
)

type RoutingSignals interface {
	TryIdempotencyFastPath(ctx context.Context, merchantID, idempotencyKey string) (bool, error)
	RoutingWeights(ctx context.Context, fallback map[string]int) (map[string]int, error)
	RecordOutcome(ctx context.Context, paymentID, providerID, outcome string) error
}

type paymentService struct {
	payments  repository.PaymentRepository
	providers repository.ProviderRepository
	router    ProviderRoutingService
	executor  ProviderExecutionService
	limiter   *ProviderRateLimiter
	signals   RoutingSignals
	ledger    *LedgerService
}

var _ PaymentService = (*paymentService)(nil)

var ErrInvalidPayment = errors.New("invalid payment request")
var ErrInvalidTransactionID = errors.New("invalid transaction ID")

func NewPaymentService(payments repository.PaymentRepository, providers repository.ProviderRepository, router ProviderRoutingService, executor ProviderExecutionService, limiter *ProviderRateLimiter, signals RoutingSignals) PaymentService {
	if limiter == nil {
		limiter = NewProviderRateLimiter(nil)
	}
	return &paymentService{payments: payments, providers: providers, router: router, executor: executor, limiter: limiter, signals: signals, ledger: NewLedgerService(payments)}
}

func (s *paymentService) CreatePayment(ctx context.Context, payment *domain.Payment) (*domain.Payment, error) {
	if err := validatePayment(payment); err != nil {
		return nil, err
	}
	payment.MerchantID = strings.TrimSpace(payment.MerchantID)
	payment.ReferenceID = strings.TrimSpace(payment.ReferenceID)
	payment.IdempotencyKey = strings.TrimSpace(payment.IdempotencyKey)
	payment.ID = uuid.NewString()
	payment.Currency = strings.ToUpper(strings.TrimSpace(payment.Currency))
	payment.Mode = strings.ToUpper(strings.TrimSpace(payment.Mode))
	payment.RequestFingerprint = requestFingerprint(payment)
	payment.Status = domain.PaymentPending
	if s.signals != nil {
		if acquired, cacheErr := s.signals.TryIdempotencyFastPath(ctx, payment.MerchantID, payment.IdempotencyKey); cacheErr == nil && !acquired {
			if existing, lookupErr := s.payments.GetByIdempotency(ctx, payment.MerchantID, payment.IdempotencyKey); lookupErr == nil {
				if existing.RequestFingerprint != payment.RequestFingerprint {
					return nil, repository.ErrIdempotencyConflict
				}
				return existing, nil
			}
		}
	}
	current, created, err := s.payments.CreateOrGet(ctx, payment)
	if err != nil {
		return nil, err
	}
	if !created {
		return current, nil
	}
	eligible, err := s.providers.GetActiveProviders(ctx)
	if err != nil {
		return current, err
	}
	fallback := make(map[string]int, len(eligible))
	for i := range eligible {
		fallback[eligible[i].ID] = eligible[i].RoutingWeight
	}
	if s.signals != nil {
		if weights, routeErr := s.signals.RoutingWeights(ctx, fallback); routeErr == nil {
			for i := range eligible {
				if weight, ok := weights[eligible[i].ID]; ok {
					eligible[i].RoutingWeight = weight
				}
			}
		}
	}
	selected, err := s.router.SelectProvider(eligible)
	if err != nil {
		return current, nil
	}
	if err = s.payments.StartProviderAttempt(ctx, current.ID, selected.ID); err != nil {
		return s.payments.Get(ctx, current.ID)
	}
	current.ProviderID = selected.ID
	providerCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	release, err := s.limiter.Acquire(providerCtx, selected.Name)
	if err != nil {
		// The provider was never called, so this must not count against its health.
		return s.resolveUnknown(ctx, current)
	}
	response, callErr := s.executor.Execute(providerCtx, selected.Name, provider.PaymentRequest{PaymentID: current.ID, IdempotencyKey: current.ID, Amount: current.Amount, Currency: current.Currency})
	if errors.Is(callErr, provider.ErrRateLimited) {
		s.limiter.Backoff(selected.Name)
	} else if callErr == nil {
		s.limiter.ObserveSuccess(selected.Name)
	}
	release()
	if callErr != nil || response == nil {
		if ctx.Err() == nil { // A disconnected client says nothing about provider health.
			s.recordOutcome(current.ID, selected.ID, string(domain.PaymentUnknown))
		}
		return s.resolveUnknown(ctx, current)
	}
	writeCtx, writeCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer writeCancel()
	status := normalizeProviderStatus(response.Status)
	switch status {
	case domain.PaymentCaptured:
		current.Status = status
		current.ProviderReferenceID = response.ProviderReferenceID
		err = s.ledger.PostCapturedPayment(writeCtx, current)
	case domain.PaymentFailed, domain.PaymentUnknown:
		err = s.payments.Resolve(writeCtx, current.ID, status, response.ProviderReferenceID)
	}
	if err != nil {
		return current, err
	}
	current.Status = status
	current.ProviderReferenceID = response.ProviderReferenceID
	outcome := string(status)
	if status == domain.PaymentCaptured {
		outcome = provider.OutcomeSuccess
	}
	s.recordOutcome(current.ID, selected.ID, outcome)
	return current, nil
}

func (s *paymentService) resolveUnknown(ctx context.Context, payment *domain.Payment) (*domain.Payment, error) {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.payments.Resolve(writeCtx, payment.ID, domain.PaymentUnknown, ""); err != nil {
		return payment, err
	}
	payment.Status = domain.PaymentUnknown
	return payment, nil
}

func (s *paymentService) recordOutcome(paymentID, providerID, outcome string) {
	if s.signals == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_ = s.signals.RecordOutcome(ctx, paymentID, providerID, outcome)
}

func (s *paymentService) GetPayment(ctx context.Context, paymentID string) (*domain.Payment, error) {
	if _, err := uuid.Parse(paymentID); err != nil {
		return nil, ErrInvalidTransactionID
	}
	return s.payments.Get(ctx, paymentID)
}

func validatePayment(payment *domain.Payment) error {
	if payment == nil {
		return fmt.Errorf("%w: payment is required", ErrInvalidPayment)
	}
	if strings.TrimSpace(payment.MerchantID) == "" || len(payment.MerchantID) > 64 {
		return fmt.Errorf("%w: invalid merchant ID", ErrInvalidPayment)
	}
	if strings.TrimSpace(payment.ReferenceID) == "" || len(payment.ReferenceID) > 128 {
		return fmt.Errorf("%w: invalid reference ID", ErrInvalidPayment)
	}
	if strings.TrimSpace(payment.IdempotencyKey) == "" || len(payment.IdempotencyKey) > 128 {
		return fmt.Errorf("%w: invalid idempotency key", ErrInvalidPayment)
	}
	if payment.Amount <= 0 {
		return fmt.Errorf("%w: amount must be positive", ErrInvalidPayment)
	}
	currency := strings.ToUpper(strings.TrimSpace(payment.Currency))
	if len(currency) != 3 {
		return fmt.Errorf("%w: currency must be a three-letter code", ErrInvalidPayment)
	}
	for _, r := range currency {
		if r < 'A' || r > 'Z' {
			return fmt.Errorf("%w: currency must be a three-letter code", ErrInvalidPayment)
		}
	}
	mode := strings.ToUpper(strings.TrimSpace(payment.Mode))
	if len(mode) == 0 || len(mode) > 32 {
		return fmt.Errorf("%w: invalid payment mode", ErrInvalidPayment)
	}
	for i, r := range mode {
		if i == 0 && (r < 'A' || r > 'Z') {
			return fmt.Errorf("%w: invalid payment mode", ErrInvalidPayment)
		}
		if i > 0 && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' {
			return fmt.Errorf("%w: invalid payment mode", ErrInvalidPayment)
		}
	}
	return nil
}

func requestFingerprint(payment *domain.Payment) string {
	canonical := strings.Join([]string{payment.ReferenceID, strings.ToUpper(strings.TrimSpace(payment.Currency)), strings.ToUpper(strings.TrimSpace(payment.Mode)), strconv.FormatInt(payment.Amount, 10)}, "\x00")
	checksum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(checksum[:])
}

func normalizeProviderStatus(status string) domain.PaymentStatus {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "SUCCESS", "CAPTURED":
		return domain.PaymentCaptured
	case "FAILED":
		return domain.PaymentFailed
	default:
		return domain.PaymentUnknown
	}
}

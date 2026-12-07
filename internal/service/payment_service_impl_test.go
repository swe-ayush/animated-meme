package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"payment-orch/internal/domain"
	"payment-orch/internal/provider"
	"payment-orch/internal/repository"
)

type memoryPaymentRepository struct {
	mu             sync.Mutex
	byID           map[string]*domain.Payment
	byKey          map[string]string
	ledgerPostings int
}

func newMemoryPaymentRepository() *memoryPaymentRepository {
	return &memoryPaymentRepository{byID: make(map[string]*domain.Payment), byKey: make(map[string]string)}
}
func (r *memoryPaymentRepository) CreateOrGet(_ context.Context, p *domain.Payment) (*domain.Payment, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := p.MerchantID + "\x00" + p.IdempotencyKey
	if id, ok := r.byKey[key]; ok {
		existing := r.byID[id]
		if existing.RequestFingerprint != p.RequestFingerprint {
			return nil, false, repository.ErrIdempotencyConflict
		}
		copy := *existing
		return &copy, false, nil
	}
	copy := *p
	copy.CreatedAt = time.Now()
	r.byID[p.ID] = &copy
	r.byKey[key] = p.ID
	result := copy
	return &result, true, nil
}
func (r *memoryPaymentRepository) GetByIdempotency(_ context.Context, merchant, key string) (*domain.Payment, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id, ok := r.byKey[merchant+"\x00"+key]
	if !ok {
		return nil, errors.New("not found")
	}
	copy := *r.byID[id]
	return &copy, nil
}
func (r *memoryPaymentRepository) Get(_ context.Context, id string) (*domain.Payment, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.byID[id]
	if !ok {
		return nil, errors.New("not found")
	}
	copy := *p
	return &copy, nil
}
func (r *memoryPaymentRepository) StartProviderAttempt(_ context.Context, id, providerID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.byID[id]
	if p == nil || p.Status != domain.PaymentPending {
		return ErrInvalidPayment
	}
	p.ProviderID = providerID
	p.Status = domain.PaymentProcessing
	return nil
}
func (r *memoryPaymentRepository) Resolve(_ context.Context, id string, status domain.PaymentStatus, ref string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.byID[id]
	if p == nil {
		return errors.New("not found")
	}
	if p.Status == domain.PaymentCaptured || p.Status == domain.PaymentFailed {
		return ErrInvalidPayment
	}
	p.Status = status
	p.ProviderReferenceID = ref
	return nil
}
func (r *memoryPaymentRepository) CaptureAndPost(_ context.Context, id, ref string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.byID[id]
	if p == nil {
		return errors.New("not found")
	}
	if p.Status == domain.PaymentFailed {
		return ErrInvalidPayment
	}
	if p.Status != domain.PaymentCaptured {
		p.Status = domain.PaymentCaptured
		r.ledgerPostings++
	}
	p.ProviderReferenceID = ref
	return nil
}
func (r *memoryPaymentRepository) ClaimReconciliation(context.Context, int) ([]domain.ReconciliationJob, error) {
	return nil, nil
}
func (r *memoryPaymentRepository) RetryReconciliation(context.Context, domain.ReconciliationJob) error {
	return nil
}
func (r *memoryPaymentRepository) UpdateProviderAttempt(context.Context, string, string, string) error {
	return nil
}

type memoryProviderRepository struct{ providers []domain.Provider }

func (r memoryProviderRepository) GetByID(_ context.Context, id string) (*domain.Provider, error) {
	for i := range r.providers {
		if r.providers[i].ID == id {
			return &r.providers[i], nil
		}
	}
	return nil, errors.New("not found")
}
func (r memoryProviderRepository) GetActiveProviders(context.Context) ([]domain.Provider, error) {
	return append([]domain.Provider(nil), r.providers...), nil
}

type testExecutor struct {
	response *provider.PaymentResponse
	err      error
	calls    atomic.Int32
	delay    time.Duration
}

func (e *testExecutor) Execute(ctx context.Context, _ string, _ provider.PaymentRequest) (*provider.PaymentResponse, error) {
	e.calls.Add(1)
	if e.delay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(e.delay):
		}
	}
	return e.response, e.err
}

func TestPaymentServiceProviderOutcomesAndLedger(t *testing.T) {
	cases := []struct {
		name, status string
		response     *provider.PaymentResponse
		callErr      error
		wantLedger   int
	}{{"captured", "CAPTURED", &provider.PaymentResponse{Status: "SUCCESS", ProviderReferenceID: "provider-ref"}, nil, 1}, {"failed", "FAILED", &provider.PaymentResponse{Status: "FAILED"}, nil, 0}, {"unknown", "UNKNOWN", nil, errors.New("provider timeout"), 0}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := newMemoryPaymentRepository()
			executor := &testExecutor{response: tc.response, err: tc.callErr}
			svc := newTestPaymentService(repo, executor, []domain.Provider{{ID: uuid.NewString(), Name: "MOCK", Status: domain.ProviderActive, RoutingWeight: 1}})
			payment, err := svc.CreatePayment(context.Background(), validPayment())
			if err != nil {
				t.Fatal(err)
			}
			if string(payment.Status) != tc.status {
				t.Fatalf("status=%s want %s", payment.Status, tc.status)
			}
			if repo.ledgerPostings != tc.wantLedger {
				t.Fatalf("ledger postings=%d want %d", repo.ledgerPostings, tc.wantLedger)
			}
		})
	}
}

func TestPaymentServiceConcurrentIdempotency(t *testing.T) {
	repo := newMemoryPaymentRepository()
	executor := &testExecutor{response: &provider.PaymentResponse{Status: "SUCCESS"}, delay: 20 * time.Millisecond}
	svc := newTestPaymentService(repo, executor, []domain.Provider{{ID: uuid.NewString(), Name: "MOCK", Status: domain.ProviderActive, RoutingWeight: 1}})
	const callers = 40
	start := make(chan struct{})
	var group sync.WaitGroup
	ids := make(chan string, callers)
	errs := make(chan error, callers)
	for range callers {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			p, err := svc.CreatePayment(context.Background(), validPayment())
			if err != nil {
				errs <- err
				return
			}
			ids <- p.ID
		}()
	}
	close(start)
	group.Wait()
	close(ids)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	var paymentID string
	for id := range ids {
		if paymentID == "" {
			paymentID = id
		} else if paymentID != id {
			t.Fatalf("concurrent retry returned %s and %s", paymentID, id)
		}
	}
	if calls := executor.calls.Load(); calls != 1 {
		t.Fatalf("provider called %d times; want 1", calls)
	}
	if repo.ledgerPostings != 1 {
		t.Fatalf("ledger postings=%d; want 1", repo.ledgerPostings)
	}
}

func TestPaymentServiceRejectsIdempotencyKeyReuse(t *testing.T) {
	repo := newMemoryPaymentRepository()
	svc := newTestPaymentService(repo, &testExecutor{response: &provider.PaymentResponse{Status: "SUCCESS"}}, []domain.Provider{{ID: uuid.NewString(), Name: "MOCK", Status: domain.ProviderActive, RoutingWeight: 1}})
	if _, err := svc.CreatePayment(context.Background(), validPayment()); err != nil {
		t.Fatal(err)
	}
	conflict := validPayment()
	conflict.Amount++
	if _, err := svc.CreatePayment(context.Background(), conflict); !errors.Is(err, repository.ErrIdempotencyConflict) {
		t.Fatalf("CreatePayment() error=%v; want idempotency conflict", err)
	}
}

func TestPaymentServiceLeavesPaymentPendingWithoutEligibleProvider(t *testing.T) {
	repo := newMemoryPaymentRepository()
	svc := newTestPaymentService(repo, &testExecutor{}, []domain.Provider{{ID: uuid.NewString(), Name: "OFFLINE", Status: domain.ProviderInactive, RoutingWeight: 10}})
	payment, err := svc.CreatePayment(context.Background(), validPayment())
	if err != nil {
		t.Fatal(err)
	}
	if payment.Status != domain.PaymentPending {
		t.Fatalf("payment status=%s; want PENDING", payment.Status)
	}
}

func TestPaymentServiceFailsOpenWhenRedisIsUnavailable(t *testing.T) {
	repo := newMemoryPaymentRepository()
	executor := &testExecutor{response: &provider.PaymentResponse{Status: "SUCCESS"}}
	providers := memoryProviderRepository{providers: []domain.Provider{{ID: uuid.NewString(), Name: "MOCK", Status: domain.ProviderActive, RoutingWeight: 1}}}
	svc := NewPaymentService(repo, providers, NewProviderRoutingService(), executor, NewProviderRateLimiter(nil), unavailableRoutingSignals{})
	payment, err := svc.CreatePayment(context.Background(), validPayment())
	if err != nil {
		t.Fatal(err)
	}
	if payment.Status != domain.PaymentCaptured {
		t.Fatalf("payment status=%s; want CAPTURED", payment.Status)
	}
}

func TestPaymentServiceValidatesRequiredFields(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*domain.Payment)
	}{
		{"merchant", func(p *domain.Payment) { p.MerchantID = " " }},
		{"reference", func(p *domain.Payment) { p.ReferenceID = "" }},
		{"idempotency key", func(p *domain.Payment) { p.IdempotencyKey = "" }},
		{"amount", func(p *domain.Payment) { p.Amount = 0 }},
		{"currency", func(p *domain.Payment) { p.Currency = "IN1" }},
		{"payment mode", func(p *domain.Payment) { p.Mode = "_UPI" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := newMemoryPaymentRepository()
			svc := newTestPaymentService(repo, &testExecutor{}, nil)
			payment := validPayment()
			tc.mutate(payment)
			if _, err := svc.CreatePayment(context.Background(), payment); !errors.Is(err, ErrInvalidPayment) {
				t.Fatalf("CreatePayment() error=%v; want ErrInvalidPayment", err)
			}
			if len(repo.byID) != 0 {
				t.Fatal("invalid payment was persisted")
			}
		})
	}
}

type unavailableRoutingSignals struct{}

func (unavailableRoutingSignals) TryIdempotencyFastPath(context.Context, string, string) (bool, error) {
	return false, errors.New("Redis unavailable")
}
func (unavailableRoutingSignals) RoutingWeights(context.Context, map[string]int) (map[string]int, error) {
	return nil, errors.New("Redis unavailable")
}
func (unavailableRoutingSignals) RecordOutcome(context.Context, string, string, string) error {
	return errors.New("Redis unavailable")
}

func newTestPaymentService(repo *memoryPaymentRepository, executor ProviderExecutionService, providers []domain.Provider) PaymentService {
	return NewPaymentService(repo, memoryProviderRepository{providers: providers}, NewProviderRoutingService(), executor, NewProviderRateLimiter(nil), nil)
}
func validPayment() *domain.Payment {
	return &domain.Payment{MerchantID: "merchant", ReferenceID: "order", IdempotencyKey: "same-key", Amount: 100, Currency: "INR", Mode: "UPI"}
}

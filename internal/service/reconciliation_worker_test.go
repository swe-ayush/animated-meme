package service

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"payment-orch/internal/domain"
	"payment-orch/internal/provider"
)

// backlogRepository hands out queued jobs in batches, as the PostgreSQL claim does.
type backlogRepository struct {
	*memoryPaymentRepository
	queueMu sync.Mutex
	queue   []domain.ReconciliationJob
	retried int
}

func (r *backlogRepository) ClaimReconciliation(_ context.Context, limit int) ([]domain.ReconciliationJob, error) {
	r.queueMu.Lock()
	defer r.queueMu.Unlock()
	n := min(limit, len(r.queue))
	jobs := r.queue[:n]
	r.queue = r.queue[n:]
	return jobs, nil
}

func (r *backlogRepository) RetryReconciliation(context.Context, domain.ReconciliationJob) error {
	r.queueMu.Lock()
	defer r.queueMu.Unlock()
	r.retried++
	return nil
}

func newBacklog(size int, statusOutcome string) (*backlogRepository, *ReconciliationWorker) {
	repo := &backlogRepository{memoryPaymentRepository: newMemoryPaymentRepository()}
	for i := range size {
		id := fmt.Sprintf("payment-%d", i)
		repo.byID[id] = &domain.Payment{ID: id, Status: domain.PaymentUnknown, ProviderID: "p1"}
		repo.queue = append(repo.queue, domain.ReconciliationJob{PaymentID: id, ProviderID: "p1", Amount: 100, Currency: "INR"})
	}
	providers := memoryProviderRepository{providers: []domain.Provider{{ID: "p1", Name: "STRIPE", Status: domain.ProviderActive, RoutingWeight: 1}}}
	adapter := provider.NewMockStripe(provider.MockBehavior{StatusOutcome: statusOutcome})
	return repo, NewReconciliationWorker(repo, providers, nil, []provider.Provider{adapter}, NewProviderRoutingService(), nil, nil, nil)
}

func TestReconciliationDrainsBacklogInOneSweep(t *testing.T) {
	const backlog = 3*reconcileBatchSize + 5
	repo, worker := newBacklog(backlog, provider.OutcomeSuccess)
	worker.reconcileDue(context.Background())
	if len(repo.queue) != 0 || repo.ledgerPostings != backlog {
		t.Fatalf("left %d queued with %d ledger postings; want 0 and %d", len(repo.queue), repo.ledgerPostings, backlog)
	}
}

func TestReconciliationReschedulesUnresolvedPayments(t *testing.T) {
	repo, worker := newBacklog(3, provider.OutcomeUnknown)
	worker.reconcileDue(context.Background())
	if repo.retried != 3 || repo.ledgerPostings != 0 {
		t.Fatalf("retried=%d ledger postings=%d; want 3 and 0", repo.retried, repo.ledgerPostings)
	}
}

type outcomeRecorder struct {
	mu       sync.Mutex
	outcomes map[string]int
}

func (r *outcomeRecorder) TryIdempotencyFastPath(context.Context, string, string) (bool, error) {
	return true, nil
}

func (r *outcomeRecorder) RoutingWeights(_ context.Context, fallback map[string]int) (map[string]int, error) {
	return fallback, nil
}

func (r *outcomeRecorder) RecordOutcome(_ context.Context, _, _, outcome string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.outcomes[outcome]++
	return nil
}

func TestReconciliationCountsOnlyPaymentCallsForRouting(t *testing.T) {
	cases := []struct {
		name          string
		statusOutcome string
		want          int
	}{
		{"status lookup is not counted again", provider.OutcomeSuccess, 0},
		{"payment call after NOT_FOUND is counted", provider.OutcomeNotFound, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo, worker := newBacklog(1, tc.statusOutcome)
			recorder := &outcomeRecorder{outcomes: map[string]int{}}
			worker.signals = recorder
			worker.reconcileDue(context.Background())
			if repo.ledgerPostings != 1 || recorder.outcomes[provider.OutcomeSuccess] != tc.want {
				t.Fatalf("ledger postings=%d outcomes=%v; want 1 posting and %d SUCCESS", repo.ledgerPostings, recorder.outcomes, tc.want)
			}
		})
	}
}

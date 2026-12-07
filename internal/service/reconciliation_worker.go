package service

import (
	"context"
	"errors"
	"log"
	"strings"
	"sync"
	"time"

	"payment-orch/internal/domain"
	"payment-orch/internal/provider"
	"payment-orch/internal/repository"
)

type OutcomeAggregator interface {
	AggregateOutcomes(ctx context.Context, limit int) error
	ProviderMetrics(ctx context.Context) (map[string]domain.ProviderRoutingMetrics, error)
}

type ReconciliationWorker struct {
	payments       repository.PaymentRepository
	providers      repository.ProviderRepository
	providerStatus repository.ProviderStatusRepository
	adapters       map[string]provider.Provider
	router         ProviderRoutingService
	limiter        *ProviderRateLimiter
	signals        RoutingSignals
	aggregator     OutcomeAggregator
}

func NewReconciliationWorker(payments repository.PaymentRepository, providers repository.ProviderRepository, statuses repository.ProviderStatusRepository, adapters []provider.Provider, router ProviderRoutingService, limiter *ProviderRateLimiter, signals RoutingSignals, aggregator OutcomeAggregator) *ReconciliationWorker {
	adapterMap := make(map[string]provider.Provider, len(adapters))
	for _, adapter := range adapters {
		if adapter != nil {
			adapterMap[adapter.Name()] = adapter
		}
	}
	if limiter == nil {
		limiter = NewProviderRateLimiter(nil)
	}
	return &ReconciliationWorker{payments: payments, providers: providers, providerStatus: statuses, adapters: adapterMap, router: router, limiter: limiter, signals: signals, aggregator: aggregator}
}

func (w *ReconciliationWorker) Run(ctx context.Context) {
	reconcileTicker := time.NewTicker(5 * time.Minute)
	defer reconcileTicker.Stop()
	aggregateTicker := time.NewTicker(5 * time.Second)
	defer aggregateTicker.Stop()
	w.reconcileBatch(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-reconcileTicker.C:
			w.reconcileBatch(ctx)
		case <-aggregateTicker.C:
			w.aggregateOutcomes(ctx)
		}
	}
}

func (w *ReconciliationWorker) reconcileBatch(ctx context.Context) {
	claimCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	jobs, err := w.payments.ClaimReconciliation(claimCtx, 20)
	cancel()
	if err != nil {
		log.Printf("claim reconciliation batch: %v", err)
		return
	}
	if len(jobs) == 0 {
		return
	}
	type result struct {
		job      domain.ReconciliationJob
		resolved bool
	}
	work := make(chan domain.ReconciliationJob, 16)
	results := make(chan result, len(jobs))
	var workers sync.WaitGroup
	for range 4 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for job := range work {
				results <- result{job: job, resolved: w.reconcile(ctx, job)}
			}
		}()
	}
	for _, job := range jobs {
		work <- job
	}
	close(work)
	workers.Wait()
	close(results)
	for item := range results {
		if item.resolved {
			continue
		}
		retryCtx, retryCancel := context.WithTimeout(ctx, time.Second)
		if err := w.payments.RetryReconciliation(retryCtx, item.job); err != nil {
			log.Printf("schedule reconciliation retry for %s: %v", item.job.PaymentID, err)
		}
		retryCancel()
	}
}

func (w *ReconciliationWorker) reconcile(parent context.Context, job domain.ReconciliationJob) bool {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	var adapter provider.Provider
	if job.ProviderID == "" {
		eligible, err := w.providers.GetActiveProviders(ctx)
		if err != nil {
			return false
		}
		fallback := make(map[string]int, len(eligible))
		for i := range eligible {
			fallback[eligible[i].ID] = eligible[i].RoutingWeight
		}
		if w.signals != nil {
			if weights, err := w.signals.RoutingWeights(ctx, fallback); err == nil {
				for i := range eligible {
					if weight, ok := weights[eligible[i].ID]; ok {
						eligible[i].RoutingWeight = weight
					}
				}
			}
		}
		selected, err := w.router.SelectProvider(eligible)
		if err != nil {
			return false
		}
		if err = w.payments.StartProviderAttempt(ctx, job.PaymentID, selected.ID); err != nil {
			return false
		}
		job.ProviderID = selected.ID
		adapter = w.adapters[selected.Name]
		if adapter == nil {
			return false
		}
		release, err := w.limiter.Acquire(ctx, selected.Name)
		if err != nil {
			return false
		}
		response, callErr := adapter.Pay(ctx, provider.PaymentRequest{PaymentID: job.PaymentID, IdempotencyKey: job.PaymentID, Amount: job.Amount, Currency: job.Currency})
		if errors.Is(callErr, provider.ErrRateLimited) {
			w.limiter.Backoff(selected.Name)
		} else if callErr == nil {
			w.limiter.ObserveSuccess(selected.Name)
		}
		release()
		if callErr != nil || response == nil {
			_ = w.payments.UpdateProviderAttempt(ctx, job.PaymentID, "UNKNOWN", "")
			return false
		}
		return w.applyOutcome(ctx, job, response)
	}
	providerRecord, err := w.providers.GetByID(ctx, job.ProviderID)
	if err != nil {
		return false
	}
	adapter = w.adapters[providerRecord.Name]
	checker, ok := adapter.(provider.StatusChecker)
	if !ok {
		return false
	}
	release, err := w.limiter.Acquire(ctx, providerRecord.Name)
	if err != nil {
		return false
	}
	response, err := checker.Status(ctx, job.ProviderReferenceID, job.PaymentID)
	if errors.Is(err, provider.ErrRateLimited) {
		w.limiter.Backoff(providerRecord.Name)
	} else if err == nil {
		w.limiter.ObserveSuccess(providerRecord.Name)
	}
	release()
	if err != nil || response == nil {
		return false
	}
	if strings.EqualFold(response.Status, provider.OutcomeNotFound) {
		release, err = w.limiter.Acquire(ctx, providerRecord.Name)
		if err != nil {
			return false
		}
		response, err = adapter.Pay(ctx, provider.PaymentRequest{PaymentID: job.PaymentID, IdempotencyKey: job.PaymentID, Amount: job.Amount, Currency: job.Currency})
		if errors.Is(err, provider.ErrRateLimited) {
			w.limiter.Backoff(providerRecord.Name)
		} else if err == nil {
			w.limiter.ObserveSuccess(providerRecord.Name)
		}
		release()
		if err != nil || response == nil {
			return false
		}
	}
	return w.applyOutcome(ctx, job, response)
}

func (w *ReconciliationWorker) applyOutcome(ctx context.Context, job domain.ReconciliationJob, response *provider.PaymentResponse) bool {
	writeCtx, writeCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer writeCancel()
	switch normalizeProviderStatus(response.Status) {
	case domain.PaymentCaptured:
		if err := w.payments.CaptureAndPost(writeCtx, job.PaymentID, response.ProviderReferenceID); err != nil {
			log.Printf("reconciliation capture for %s: %v", job.PaymentID, err)
			return false
		}
		w.recordOutcome(job.PaymentID, job.ProviderID, provider.OutcomeSuccess)
		return true
	case domain.PaymentFailed:
		if err := w.payments.Resolve(writeCtx, job.PaymentID, domain.PaymentFailed, response.ProviderReferenceID); err != nil {
			log.Printf("reconciliation failure update for %s: %v", job.PaymentID, err)
			return false
		}
		w.recordOutcome(job.PaymentID, job.ProviderID, provider.OutcomeFailed)
		return true
	default:
		_ = w.payments.UpdateProviderAttempt(writeCtx, job.PaymentID, "UNKNOWN", response.ProviderReferenceID)
		return false
	}
}

func (w *ReconciliationWorker) recordOutcome(paymentID, providerID, outcome string) {
	if w.signals == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_ = w.signals.RecordOutcome(ctx, paymentID, providerID, outcome)
}

func (w *ReconciliationWorker) aggregateOutcomes(parent context.Context) {
	if w.aggregator == nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, time.Second)
	defer cancel()
	if err := w.aggregator.AggregateOutcomes(ctx, 256); err != nil {
		return
	}
	metrics, err := w.aggregator.ProviderMetrics(ctx)
	if err != nil {
		return
	}
	for providerID, metric := range metrics {
		if metric.Outcomes == 0 {
			continue
		}
		if err := w.providerStatus.UpdateRoutingMetrics(ctx, providerID, metric); err != nil {
			log.Printf("update provider routing metrics for %s: %v", providerID, err)
		}
	}
}

package infrastructure

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"payment-orch/internal/domain"
	"payment-orch/internal/provider"
	"payment-orch/internal/service"
)

// The provider charges the customer but its response is lost. Recovery must find the charge
// and post it to the ledger exactly once.
func TestLostResponseIsRecoveredWithOnePosting(t *testing.T) {
	dsn := os.Getenv("DB_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB_TEST_DSN to run PostgreSQL integration tests")
	}
	db, cleanup := isolatedDatabase(t, dsn)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	providers := &ProviderStore{DB: db}
	if err := providers.SeedMockProviders(ctx); err != nil {
		t.Fatal(err)
	}
	payments := &PaymentStore{DB: db}
	lost := provider.MockBehavior{PaymentOutcome: provider.OutcomeLostResponse}
	adapters := []provider.Provider{provider.NewMockRazorpay(lost), provider.NewMockStripe(lost)}
	router := service.NewProviderRoutingService()
	svc := service.NewPaymentService(payments, providers, router, service.NewProviderExecutionService(adapters), nil, nil)

	payment, err := svc.CreatePayment(ctx, &domain.Payment{MerchantID: "m", ReferenceID: "o", IdempotencyKey: "k", Amount: 1200, Currency: "INR", Mode: "UPI"})
	if err != nil {
		t.Fatal(err)
	}
	if payment.Status != domain.PaymentUnknown {
		t.Fatalf("status after lost response=%s; want UNKNOWN", payment.Status)
	}

	makeReconcilable(t, db)
	workerCtx, stop := context.WithCancel(ctx)
	defer stop()
	for range 2 { // Two replicas compete for the same payment.
		worker := service.NewReconciliationWorker(payments, providers, providers, adapters, router, nil, nil, nil)
		worker.Interval = 20 * time.Millisecond
		done := make(chan struct{})
		go func() { defer close(done); worker.Run(workerCtx) }()
		defer func() { stop(); <-done }()
	}
	for payment.Status != domain.PaymentCaptured {
		if payment, err = svc.GetPayment(ctx, payment.ID); err != nil {
			t.Fatalf("payment was not recovered: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	var postings, entries int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM ledger_postings WHERE txn_id=$1),(SELECT count(*) FROM ledger_entries WHERE txn_id=$1)`, payment.ID).Scan(&postings, &entries); err != nil {
		t.Fatal(err)
	}
	if postings != 1 || entries != 2 {
		t.Fatalf("postings=%d entries=%d; want 1 and 2", postings, entries)
	}
}

func TestReconciliationClaimUsesPartialIndex(t *testing.T) {
	dsn := os.Getenv("DB_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB_TEST_DSN to run PostgreSQL integration tests")
	}
	db, cleanup := isolatedDatabase(t, dsn)
	defer cleanup()
	if _, err := db.Exec(`INSERT INTO payments(txn_id,merchant_id,ref_id,idempotency_key,request_fingerprint,amount_minor,currency,payment_status,payment_mode)
		SELECT gen_random_uuid(),'m','r'||i,'k'||i,'f',100,'INR',CASE WHEN i%2=0 THEN 'PENDING' ELSE 'CAPTURED' END,'UPI' FROM generate_series(1,20000) i`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`ANALYZE payments`); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(`EXPLAIN ` + strings.Replace(dueReconciliationQuery, "$1", "20", 1))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line + "\n")
	}
	if !strings.Contains(plan.String(), "idx_payments_reconcile_due") {
		t.Fatalf("claim query does not use the partial index:\n%s", plan.String())
	}
}

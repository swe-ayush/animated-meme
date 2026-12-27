package infrastructure

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"payment-orch/internal/domain"
)

func TestPaymentStoreIdempotencyConcurrencyAndLedger(t *testing.T) {
	dsn := os.Getenv("DB_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB_TEST_DSN to run PostgreSQL integration tests")
	}
	db, cleanup := isolatedDatabase(t, dsn)
	defer cleanup()
	store := &PaymentStore{DB: db}
	const requests = 32
	start := make(chan struct{})
	var group sync.WaitGroup
	var mu sync.Mutex
	created := 0
	var paymentID string
	for range requests {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			candidate := &domain.Payment{ID: uuid.NewString(), MerchantID: "merchant-test", ReferenceID: "order-test", IdempotencyKey: "same-key", RequestFingerprint: "same-fingerprint", Amount: 1200, Currency: "INR", Mode: "UPI", Status: domain.PaymentPending}
			current, isCreated, err := store.CreateOrGet(context.Background(), candidate)
			if err != nil {
				t.Errorf("CreateOrGet(): %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if isCreated {
				created++
			}
			if paymentID == "" {
				paymentID = current.ID
			} else if paymentID != current.ID {
				t.Errorf("concurrent requests returned multiple payment IDs")
			}
		}()
	}
	close(start)
	group.Wait()
	if created != 1 {
		t.Fatalf("created %d payments for one idempotency identity; want 1", created)
	}
	conflict := &domain.Payment{ID: uuid.NewString(), MerchantID: "merchant-test", ReferenceID: "different-order", IdempotencyKey: "same-key", RequestFingerprint: "different-fingerprint", Amount: 1200, Currency: "INR", Mode: "UPI", Status: domain.PaymentPending}
	if _, _, err := store.CreateOrGet(context.Background(), conflict); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("different request error=%v; want ErrIdempotencyConflict", err)
	}
	var posts sync.WaitGroup
	postErrors := make(chan error, 16)
	for range 16 {
		posts.Add(1)
		go func() {
			defer posts.Done()
			postErrors <- store.CaptureAndPost(context.Background(), paymentID, "provider-reference")
		}()
	}
	posts.Wait()
	close(postErrors)
	for err := range postErrors {
		if err != nil {
			t.Fatal(err)
		}
	}
	var entries int
	var debits, credits int64
	err := db.QueryRow(`SELECT count(*),COALESCE(sum(amount_minor) FILTER (WHERE entry_type='DEBIT'),0),COALESCE(sum(amount_minor) FILTER (WHERE entry_type='CREDIT'),0) FROM ledger_entries WHERE txn_id=$1`, paymentID).Scan(&entries, &debits, &credits)
	if err != nil {
		t.Fatal(err)
	}
	if entries != 2 || debits != credits || debits != 1200 {
		t.Fatalf("ledger entries=%d debit=%d credit=%d; want 2 balanced entries of 1200", entries, debits, credits)
	}
	second := &domain.Payment{ID: uuid.NewString(), MerchantID: "merchant-claim", ReferenceID: "claim-order", IdempotencyKey: "claim-key", RequestFingerprint: "claim-fingerprint", Amount: 100, Currency: "INR", Mode: "UPI", Status: domain.PaymentPending}
	if _, created, err := store.CreateOrGet(context.Background(), second); err != nil || !created {
		t.Fatalf("create claimable payment: created=%v err=%v", created, err)
	}
	if jobs, err := store.ClaimReconciliation(context.Background(), 1); err != nil || len(jobs) != 0 {
		t.Fatalf("payment inside its grace period: claimed %d jobs, err=%v; want none", len(jobs), err)
	}
	makeReconcilable(t, db)
	startClaims := make(chan struct{})
	var claimGroup sync.WaitGroup
	var claimMu sync.Mutex
	claimed := 0
	for range 8 {
		claimGroup.Add(1)
		go func() {
			defer claimGroup.Done()
			<-startClaims
			jobs, err := store.ClaimReconciliation(context.Background(), 1)
			if err != nil {
				t.Errorf("ClaimReconciliation(): %v", err)
				return
			}
			claimMu.Lock()
			claimed += len(jobs)
			claimMu.Unlock()
		}()
	}
	close(startClaims)
	claimGroup.Wait()
	if claimed != 1 {
		t.Fatalf("overlapping workers claimed %d jobs; want one", claimed)
	}
}

func TestMigrationsUpgradeLegacySchema(t *testing.T) {
	dsn := os.Getenv("DB_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB_TEST_DSN to run PostgreSQL migration tests")
	}
	db, cleanup := isolatedDatabase(t, dsn, false)
	defer cleanup()
	ctx := context.Background()
	legacyDDL := []string{
		`CREATE TABLE providers(id UUID PRIMARY KEY,name VARCHAR(100) NOT NULL UNIQUE,status VARCHAR(20) NOT NULL,routing_weight INTEGER NOT NULL DEFAULT 0,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CONSTRAINT chk_provider_status CHECK(status IN ('ACTIVE','INACTIVE')),CONSTRAINT chk_provider_weight CHECK(routing_weight>=0))`,
		`CREATE TABLE payments(id UUID PRIMARY KEY,merchant_id VARCHAR(100) NOT NULL,amount BIGINT NOT NULL,currency VARCHAR(3) NOT NULL,status VARCHAR(20) NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CONSTRAINT chk_payment_amount CHECK(amount>0),CONSTRAINT chk_payment_status CHECK(status IN ('PENDING','SUCCESS','FAILED','UNKNOWN')))`,
		`CREATE TABLE provider_attempts(id UUID PRIMARY KEY,payment_id UUID NOT NULL REFERENCES payments(id),provider_id UUID NOT NULL REFERENCES providers(id),provider_ref_id VARCHAR(255),status VARCHAR(20) NOT NULL,error_message TEXT,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CONSTRAINT chk_attempt_status CHECK(status IN ('INITIATED','SUCCESS','FAILED','UNKNOWN')))`,
		`CREATE TABLE ledger_entries(id UUID PRIMARY KEY,payment_id UUID NOT NULL REFERENCES payments(id),account_id VARCHAR(100) NOT NULL,entry_type VARCHAR(10) NOT NULL,amount BIGINT NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CONSTRAINT chk_ledger_entry_type CHECK(entry_type IN ('DEBIT','CREDIT')),CONSTRAINT chk_ledger_amount CHECK(amount>0))`,
	}
	for _, statement := range legacyDDL {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	providerID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	paymentID := uuid.MustParse("00000000-0000-4000-8000-000000000101")
	if _, err := db.ExecContext(ctx, `INSERT INTO providers(id,name,status,routing_weight) VALUES($1,'LEGACY','ACTIVE',10)`, providerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO payments(id,merchant_id,amount,currency,status) VALUES($1,'merchant-legacy',500,'INR','SUCCESS')`, paymentID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO provider_attempts(id,payment_id,provider_id,provider_ref_id,status) VALUES($1,$2,$3,'legacy-ref','SUCCESS')`, uuid.New(), paymentID, providerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ledger_entries(id,payment_id,account_id,entry_type,amount) VALUES($1,$2,'merchant-legacy','DEBIT',500),($3,$2,'provider_clearing','CREDIT',500)`, uuid.New(), paymentID, uuid.New()); err != nil {
		t.Fatal(err)
	}
	if err := RunMigrations(ctx, db, filepath.Join("..", "..", "migrations")); err != nil {
		t.Fatal(err)
	}
	var status, currency, reference string
	if err := db.QueryRowContext(ctx, `SELECT payment_status,currency,ref_id FROM payments WHERE txn_id=$1`, paymentID).Scan(&status, &currency, &reference); err != nil {
		t.Fatal(err)
	}
	if status != "CAPTURED" || currency != "INR" || reference != "legacy/"+paymentID.String() {
		t.Fatalf("legacy payment conversion status=%s currency=%s ref=%s", status, currency, reference)
	}
	var attempts, entries int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM provider_attempts WHERE txn_id=$1 AND attempt_status='SUCCESS'`, paymentID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM ledger_entries WHERE txn_id=$1`, paymentID).Scan(&entries); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || entries != 2 {
		t.Fatalf("legacy provider attempts=%d ledger entries=%d", attempts, entries)
	}
}

// makeReconcilable ends the grace period that protects payments still being processed.
func makeReconcilable(t *testing.T, db *sql.DB) {
	t.Helper()
	if _, err := db.Exec(`UPDATE payments SET next_reconcile_at=NOW()-INTERVAL '1 second'`); err != nil {
		t.Fatal(err)
	}
}

func isolatedDatabase(t *testing.T, dsn string, migrate ...bool) (*sql.DB, func()) {
	t.Helper()
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "payment_test_" + uuid.NewString()[:8]
	if _, err = admin.Exec(`CREATE SCHEMA ` + schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		admin.Exec(`DROP SCHEMA ` + schema + ` CASCADE`)
		admin.Close()
		t.Fatal(err)
	}
	config.RuntimeParams["search_path"] = schema
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		admin.Exec(`DROP SCHEMA ` + schema + ` CASCADE`)
		admin.Close()
		t.Fatal(err)
	}
	shouldMigrate := len(migrate) == 0 || migrate[0]
	if shouldMigrate {
		dir := filepath.Join("..", "..", "migrations")
		if err = RunMigrations(ctx, db, dir); err != nil {
			db.Close()
			admin.Exec(`DROP SCHEMA ` + schema + ` CASCADE`)
			admin.Close()
			t.Fatal(fmt.Errorf("run migrations: %w", err))
		}
	}
	return db, func() {
		db.Close()
		_, dropErr := admin.Exec(`DROP SCHEMA ` + schema + ` CASCADE`)
		if dropErr != nil {
			t.Errorf("drop integration schema: %v", dropErr)
		}
		admin.Close()
	}
}

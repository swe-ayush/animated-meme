package infrastructure

import (
	"context"
	"database/sql"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"

	"payment-orch/internal/domain"
	"payment-orch/internal/repository"
)

var ErrIdempotencyConflict = repository.ErrIdempotencyConflict

const reconciliationGracePeriodSeconds = 30

var _ repository.PaymentRepository = (*PaymentStore)(nil)

type PaymentStore struct{ DB *sql.DB }

var ErrTransitionConflict = errors.New("payment state transition conflict")

func (s *PaymentStore) CreateOrGet(ctx context.Context, p *domain.Payment) (*domain.Payment, bool, error) {
	_, err := s.DB.ExecContext(ctx, `INSERT INTO payments (txn_id,merchant_id,ref_id,idempotency_key,request_fingerprint,amount_minor,currency,payment_status,payment_mode,provider_id,provider_txn_id,next_reconcile_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,NULL,NULL,NOW()+($10 * INTERVAL '1 second')) ON CONFLICT (merchant_id,idempotency_key) DO NOTHING`, p.ID, p.MerchantID, p.ReferenceID, p.IdempotencyKey, p.RequestFingerprint, p.Amount, p.Currency, p.Status, p.Mode, reconciliationGracePeriodSeconds)
	if err != nil {
		return nil, false, err
	}
	existing, err := s.GetByIdempotency(ctx, p.MerchantID, p.IdempotencyKey)
	if err != nil {
		return nil, false, err
	}
	if existing.RequestFingerprint != p.RequestFingerprint {
		return nil, false, ErrIdempotencyConflict
	}
	return existing, existing.ID == p.ID, nil
}

func (s *PaymentStore) GetByIdempotency(ctx context.Context, merchant, key string) (*domain.Payment, error) {
	return scanPayment(s.DB.QueryRowContext(ctx, `SELECT txn_id,merchant_id,ref_id,idempotency_key,request_fingerprint,amount_minor,currency,payment_status,payment_mode,COALESCE(provider_id,''),COALESCE(provider_txn_id,''),version,created_at,updated_at FROM payments WHERE merchant_id=$1 AND idempotency_key=$2`, merchant, key))
}

func (s *PaymentStore) Get(ctx context.Context, id string) (*domain.Payment, error) {
	return scanPayment(s.DB.QueryRowContext(ctx, `SELECT txn_id,merchant_id,ref_id,idempotency_key,request_fingerprint,amount_minor,currency,payment_status,payment_mode,COALESCE(provider_id,''),COALESCE(provider_txn_id,''),version,created_at,updated_at FROM payments WHERE txn_id=$1`, id))
}

func scanPayment(row *sql.Row) (*domain.Payment, error) {
	p := new(domain.Payment)
	err := row.Scan(&p.ID, &p.MerchantID, &p.ReferenceID, &p.IdempotencyKey, &p.RequestFingerprint, &p.Amount, &p.Currency, &p.Status, &p.Mode, &p.ProviderID, &p.ProviderReferenceID, &p.Version, &p.CreatedAt, &p.UpdatedAt)
	if err != nil {
		return nil, err
	}
	return p, nil
}

func (s *PaymentStore) StartProviderAttempt(ctx context.Context, paymentID, providerID string) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE payments SET provider_id=$2,payment_status='PROCESSING',next_reconcile_at=NOW()+($3 * INTERVAL '1 second'),version=version+1,updated_at=NOW() WHERE txn_id=$1 AND payment_status='PENDING' AND provider_id IS NULL`, paymentID, providerID, reconciliationGracePeriodSeconds)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return ErrTransitionConflict
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO provider_attempts(attempt_id,txn_id,provider_id,provider_idem_key,attempt_status,attempt_number) VALUES($1,$2,$3,$4,'INITIATED',1)`, uuid.NewString(), paymentID, providerID, paymentID)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *PaymentStore) Resolve(ctx context.Context, id string, status domain.PaymentStatus, providerRef string) error {
	if status != domain.PaymentUnknown && status != domain.PaymentFailed {
		return errors.New("Resolve only accepts UNKNOWN or FAILED")
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var current domain.PaymentStatus
	if err = tx.QueryRowContext(ctx, `SELECT payment_status FROM payments WHERE txn_id=$1 FOR UPDATE`, id).Scan(&current); err != nil {
		return err
	}
	if current == status {
		return tx.Commit()
	}
	if current == domain.PaymentCaptured || current == domain.PaymentFailed {
		return ErrTransitionConflict
	}
	_, err = tx.ExecContext(ctx, `UPDATE payments SET payment_status=$2,provider_txn_id=NULLIF($3,''),version=version+1,updated_at=NOW(),reconcile_lease_owner=NULL,reconcile_lease_until=NULL WHERE txn_id=$1`, id, status, providerRef)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE provider_attempts SET attempt_status=$2,provider_txn_id=COALESCE(NULLIF($3,''),provider_txn_id),updated_at=NOW() WHERE txn_id=$1 AND attempt_status IN ('INITIATED','UNKNOWN')`, id, string(status), providerRef)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *PaymentStore) CaptureAndPost(ctx context.Context, id, providerReferenceID string) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var p domain.Payment
	var status domain.PaymentStatus
	err = tx.QueryRowContext(ctx, `SELECT txn_id,merchant_id,amount_minor,currency,payment_status FROM payments WHERE txn_id=$1 FOR UPDATE`, id).Scan(&p.ID, &p.MerchantID, &p.Amount, &p.Currency, &status)
	if err != nil {
		return err
	}
	if status == domain.PaymentFailed {
		return errors.New("cannot capture a definitively failed payment without provider re-verification")
	}
	if status == domain.PaymentCaptured {
		return tx.Commit()
	}
	_, err = tx.ExecContext(ctx, `UPDATE payments SET payment_status='CAPTURED',provider_txn_id=NULLIF($2,''),version=version+1,updated_at=NOW(),reconcile_lease_owner=NULL,reconcile_lease_until=NULL WHERE txn_id=$1 AND payment_status IN ('PROCESSING','UNKNOWN','PENDING','CREATED')`, id, providerReferenceID)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE provider_attempts SET attempt_status='SUCCESS',provider_txn_id=COALESCE(NULLIF($2,''),provider_txn_id),updated_at=NOW() WHERE txn_id=$1 AND attempt_status IN ('INITIATED','UNKNOWN')`, id, providerReferenceID)
	if err != nil {
		return err
	}
	var postingID string
	err = tx.QueryRowContext(ctx, `INSERT INTO ledger_postings(txn_id,posting_type) VALUES($1,'PAYMENT_CAPTURE') ON CONFLICT(txn_id,posting_type) DO NOTHING RETURNING posting_id`, id).Scan(&postingID)
	if errors.Is(err, sql.ErrNoRows) {
		return tx.Commit()
	}
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO ledger_entries(posting_id,txn_id,account_id,entry_type,amount_minor,currency) VALUES ($1,$2,'provider_clearing','DEBIT',$3,$4),($1,$2,$5,'CREDIT',$3,$4)`, postingID, id, p.Amount, p.Currency, "merchant_payable:"+p.MerchantID)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// dueReconciliationQuery repeats the predicate of idx_payments_reconcile_due in its first
// condition. It looks redundant, but without it PostgreSQL cannot match the partial index.
const dueReconciliationQuery = `
		SELECT txn_id FROM payments
		WHERE payment_status IN ('PENDING','PROCESSING','UNKNOWN')
		  AND ((payment_status IN ('PROCESSING','UNKNOWN') AND provider_id IS NOT NULL) OR (payment_status='PENDING' AND provider_id IS NULL))
		  AND next_reconcile_at <= NOW() AND (reconcile_lease_until IS NULL OR reconcile_lease_until < NOW())
		ORDER BY next_reconcile_at,updated_at
		LIMIT $1 FOR UPDATE SKIP LOCKED
`

func (s *PaymentStore) ClaimReconciliation(ctx context.Context, limit int) ([]domain.ReconciliationJob, error) {
	if limit < 1 || limit > 256 {
		return nil, errors.New("reconciliation batch must be between 1 and 256")
	}
	owner := uuid.NewString()
	rows, err := s.DB.QueryContext(ctx, `WITH due AS (`+dueReconciliationQuery+`)
	UPDATE payments p SET reconcile_lease_owner=$2,reconcile_lease_until=NOW()+INTERVAL '20 seconds',
		reconcile_attempts=reconcile_attempts+1,updated_at=NOW()
	FROM due WHERE p.txn_id=due.txn_id
	RETURNING p.txn_id::text,COALESCE(p.provider_id::text,''),COALESCE(p.provider_txn_id,''),p.merchant_id,p.amount_minor,p.currency,p.reconcile_attempts`, limit, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := make([]domain.ReconciliationJob, 0, limit)
	for rows.Next() {
		var job domain.ReconciliationJob
		job.LeaseOwner = owner
		if err := rows.Scan(&job.PaymentID, &job.ProviderID, &job.ProviderReferenceID, &job.MerchantID, &job.Amount, &job.Currency, &job.Attempts); err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

func (s *PaymentStore) RetryReconciliation(ctx context.Context, job domain.ReconciliationJob) error {
	attempt := max(1, job.Attempts)
	delay := 5 * time.Minute * time.Duration(1<<min(attempt-1, 4))
	if delay > time.Hour {
		delay = time.Hour
	}
	delay += time.Duration(rand.Int64N(int64(delay/4) + 1))
	if delay > time.Hour {
		delay = time.Hour
	}
	_, err := s.DB.ExecContext(ctx, `UPDATE payments SET reconcile_lease_owner=NULL,reconcile_lease_until=NULL,
		next_reconcile_at=NOW()+($3 * INTERVAL '1 second')
		WHERE txn_id=$1 AND reconcile_lease_owner=$2 AND payment_status IN ('PENDING','PROCESSING','UNKNOWN')`, job.PaymentID, job.LeaseOwner, delay.Seconds())
	return err
}

func (s *PaymentStore) UpdateProviderAttempt(ctx context.Context, paymentID, status, providerReferenceID string) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE provider_attempts SET attempt_status=$2,provider_txn_id=COALESCE(NULLIF($3,''),provider_txn_id),updated_at=NOW() WHERE txn_id=$1 AND attempt_status IN ('INITIATED','UNKNOWN')`, paymentID, status, providerReferenceID)
	return err
}

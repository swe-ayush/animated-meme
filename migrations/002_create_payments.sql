CREATE TABLE IF NOT EXISTS payments (
    txn_id UUID PRIMARY KEY,
    merchant_id VARCHAR(64) NOT NULL,
    ref_id VARCHAR(128) NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,
    request_fingerprint VARCHAR(128) NOT NULL,
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    currency CHAR(3) NOT NULL,
    payment_status VARCHAR(20) NOT NULL,
    payment_mode VARCHAR(32) NOT NULL,
    provider_id VARCHAR(64),
    provider_txn_id VARCHAR(128),
    version BIGINT NOT NULL DEFAULT 0,
    reconcile_attempts INTEGER NOT NULL DEFAULT 0,
    next_reconcile_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reconcile_lease_until TIMESTAMPTZ,
    reconcile_lease_owner UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_payment_merchant_idem UNIQUE (merchant_id, idempotency_key)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='payments' AND column_name='id')
       AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='payments' AND column_name='txn_id') THEN
        ALTER TABLE payments RENAME COLUMN id TO txn_id;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='payments' AND column_name='amount')
       AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='payments' AND column_name='amount_minor') THEN
        ALTER TABLE payments RENAME COLUMN amount TO amount_minor;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='payments' AND column_name='status')
       AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='payments' AND column_name='payment_status') THEN
        ALTER TABLE payments RENAME COLUMN status TO payment_status;
    END IF;
END $$;

ALTER TABLE payments ADD COLUMN IF NOT EXISTS txn_id UUID;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS ref_id VARCHAR(128);
ALTER TABLE payments ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR(128);
ALTER TABLE payments ADD COLUMN IF NOT EXISTS request_fingerprint VARCHAR(128);
ALTER TABLE payments ADD COLUMN IF NOT EXISTS amount_minor BIGINT;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS currency CHAR(3);
ALTER TABLE payments ADD COLUMN IF NOT EXISTS payment_status VARCHAR(20);
ALTER TABLE payments ADD COLUMN IF NOT EXISTS payment_mode VARCHAR(32);
ALTER TABLE payments ADD COLUMN IF NOT EXISTS provider_id VARCHAR(64);
ALTER TABLE payments ADD COLUMN IF NOT EXISTS provider_txn_id VARCHAR(128);
ALTER TABLE payments ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS reconcile_attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS next_reconcile_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE payments ADD COLUMN IF NOT EXISTS reconcile_lease_until TIMESTAMPTZ;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS reconcile_lease_owner UUID;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE payments ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

ALTER TABLE payments DROP CONSTRAINT IF EXISTS chk_payment_status;
UPDATE payments
SET ref_id=COALESCE(NULLIF(ref_id,''),'legacy/'||txn_id::text),
    idempotency_key=COALESCE(NULLIF(idempotency_key,''),'legacy/'||txn_id::text),
    request_fingerprint=COALESCE(NULLIF(request_fingerprint,''),'legacy/'||txn_id::text),
    payment_mode=COALESCE(NULLIF(payment_mode,''),'UNKNOWN'),
    payment_status=CASE WHEN payment_status='SUCCESS' THEN 'CAPTURED' ELSE payment_status END,
    next_reconcile_at=COALESCE(next_reconcile_at,NOW()),
    updated_at=COALESCE(updated_at,created_at,NOW());

ALTER TABLE payments ALTER COLUMN txn_id SET NOT NULL;
ALTER TABLE payments ALTER COLUMN ref_id SET NOT NULL;
ALTER TABLE payments ALTER COLUMN idempotency_key SET NOT NULL;
ALTER TABLE payments ALTER COLUMN request_fingerprint SET NOT NULL;
ALTER TABLE payments ALTER COLUMN amount_minor SET NOT NULL;
ALTER TABLE payments ALTER COLUMN currency SET NOT NULL;
ALTER TABLE payments ALTER COLUMN payment_status SET NOT NULL;
ALTER TABLE payments ALTER COLUMN payment_mode SET NOT NULL;
ALTER TABLE payments ALTER COLUMN next_reconcile_at SET NOT NULL;
ALTER TABLE payments ALTER COLUMN updated_at SET NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='payments'::regclass AND conname='uq_payment_merchant_idem') THEN
        ALTER TABLE payments ADD CONSTRAINT uq_payment_merchant_idem UNIQUE (merchant_id,idempotency_key);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='payments'::regclass AND conname='chk_payment_status_v2') THEN
        ALTER TABLE payments ADD CONSTRAINT chk_payment_status_v2 CHECK (payment_status IN ('CREATED','PENDING','PROCESSING','UNKNOWN','CAPTURED','FAILED'));
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_payments_status_created ON payments (payment_status, created_at);
DROP INDEX IF EXISTS idx_payments_merchant_id;
DROP INDEX IF EXISTS idx_payments_created_at;
DROP INDEX IF EXISTS idx_payments_reconciliation;

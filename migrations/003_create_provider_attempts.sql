CREATE TABLE IF NOT EXISTS provider_status (
    provider_id UUID PRIMARY KEY REFERENCES providers(id),
    name VARCHAR(64) NOT NULL,
    last_active TIMESTAMPTZ,
    success_rate NUMERIC(5,2),
    error_rate NUMERIC(5,2),
    average_latency_ms BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS provider_attempts (
    attempt_id UUID PRIMARY KEY,
    txn_id UUID NOT NULL REFERENCES payments(txn_id),
    provider_id UUID NOT NULL REFERENCES providers(id),
    provider_txn_id VARCHAR(128),
    provider_idem_key VARCHAR(128) NOT NULL,
    attempt_status VARCHAR(20) NOT NULL,
    attempt_number INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='provider_attempts' AND column_name='id')
       AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='provider_attempts' AND column_name='attempt_id') THEN
        ALTER TABLE provider_attempts RENAME COLUMN id TO attempt_id;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='provider_attempts' AND column_name='payment_id')
       AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='provider_attempts' AND column_name='txn_id') THEN
        ALTER TABLE provider_attempts RENAME COLUMN payment_id TO txn_id;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='provider_attempts' AND column_name='provider_ref_id')
       AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='provider_attempts' AND column_name='provider_txn_id') THEN
        ALTER TABLE provider_attempts RENAME COLUMN provider_ref_id TO provider_txn_id;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='provider_attempts' AND column_name='status')
       AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='provider_attempts' AND column_name='attempt_status') THEN
        ALTER TABLE provider_attempts RENAME COLUMN status TO attempt_status;
    END IF;
END $$;

ALTER TABLE provider_attempts ADD COLUMN IF NOT EXISTS attempt_id UUID;
ALTER TABLE provider_attempts ADD COLUMN IF NOT EXISTS txn_id UUID;
ALTER TABLE provider_attempts ADD COLUMN IF NOT EXISTS provider_txn_id VARCHAR(128);
ALTER TABLE provider_attempts ADD COLUMN IF NOT EXISTS provider_idem_key VARCHAR(128);
ALTER TABLE provider_attempts ADD COLUMN IF NOT EXISTS attempt_status VARCHAR(20) NOT NULL DEFAULT 'INITIATED';
ALTER TABLE provider_attempts ADD COLUMN IF NOT EXISTS attempt_number INTEGER NOT NULL DEFAULT 1;
ALTER TABLE provider_attempts ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE provider_attempts ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

ALTER TABLE provider_attempts DROP CONSTRAINT IF EXISTS chk_attempt_status;
UPDATE provider_attempts SET provider_idem_key=COALESCE(NULLIF(provider_idem_key,''),'legacy/'||attempt_id::text);
ALTER TABLE provider_attempts ALTER COLUMN attempt_id SET NOT NULL;
ALTER TABLE provider_attempts ALTER COLUMN txn_id SET NOT NULL;
ALTER TABLE provider_attempts ALTER COLUMN provider_idem_key SET NOT NULL;
ALTER TABLE provider_attempts ALTER COLUMN attempt_status SET NOT NULL;
ALTER TABLE provider_attempts ALTER COLUMN attempt_number SET NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='provider_attempts'::regclass AND conname='uq_provider_attempt_idem') THEN
        ALTER TABLE provider_attempts ADD CONSTRAINT uq_provider_attempt_idem UNIQUE(provider_id,provider_idem_key);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='provider_attempts'::regclass AND conname='chk_provider_attempt_status_v2') THEN
        ALTER TABLE provider_attempts ADD CONSTRAINT chk_provider_attempt_status_v2 CHECK(attempt_status IN ('INITIATED','SUCCESS','FAILED','UNKNOWN'));
    END IF;
END $$;

DROP INDEX IF EXISTS idx_provider_attempts_payment_id;
DROP INDEX IF EXISTS idx_provider_attempts_txn;

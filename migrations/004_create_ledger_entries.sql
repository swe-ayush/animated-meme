CREATE TABLE IF NOT EXISTS ledger_postings (
    posting_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    txn_id UUID NOT NULL REFERENCES payments(txn_id),
    posting_type VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(txn_id, posting_type)
);

DO $$
BEGIN
    IF to_regclass('ledger_entries') IS NOT NULL
       AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='ledger_entries' AND column_name='posting_id') THEN
        ALTER TABLE ledger_entries RENAME TO ledger_entries_legacy;
    END IF;
END $$;

DROP INDEX IF EXISTS idx_ledger_entries_payment_id;

CREATE TABLE IF NOT EXISTS ledger_entries (
    id BIGSERIAL,
    posting_id UUID NOT NULL REFERENCES ledger_postings(posting_id),
    txn_id UUID NOT NULL REFERENCES payments(txn_id),
    account_id VARCHAR(64) NOT NULL,
    entry_type VARCHAR(6) NOT NULL CHECK (entry_type IN ('DEBIT','CREDIT')),
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    currency CHAR(3) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY(id,created_at)
) PARTITION BY RANGE(created_at);
CREATE TABLE IF NOT EXISTS ledger_entries_default PARTITION OF ledger_entries DEFAULT;

DO $$
BEGIN
    IF to_regclass('ledger_entries_legacy') IS NOT NULL THEN
        INSERT INTO ledger_postings(txn_id,posting_type)
        SELECT DISTINCT payment_id,'PAYMENT_CAPTURE' FROM ledger_entries_legacy
        ON CONFLICT(txn_id,posting_type) DO NOTHING;

        INSERT INTO ledger_entries(posting_id,txn_id,account_id,entry_type,amount_minor,currency,created_at)
        SELECT posting.posting_id,legacy.payment_id,legacy.account_id,legacy.entry_type,
               legacy.amount,payments.currency,legacy.created_at
        FROM ledger_entries_legacy legacy
        JOIN ledger_postings posting ON posting.txn_id=legacy.payment_id AND posting.posting_type='PAYMENT_CAPTURE'
        JOIN payments ON payments.txn_id=legacy.payment_id;

        DROP TABLE ledger_entries_legacy;
    END IF;
END $$;

DROP INDEX IF EXISTS idx_ledger_entries_txn;

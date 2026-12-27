-- The reconciliation claim query filters unresolved payments by next_reconcile_at.
-- A partial index stays small because settled payments, nearly all rows, are left out.
CREATE INDEX IF NOT EXISTS idx_payments_reconcile_due ON payments (next_reconcile_at)
    WHERE payment_status IN ('PENDING','PROCESSING','UNKNOWN');

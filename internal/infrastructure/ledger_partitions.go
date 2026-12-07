package infrastructure

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"time"
)

const ledgerPartitionLockID int64 = 714018230494732

func EnsureFutureLedgerPartitions(ctx context.Context, db *sql.DB, now time.Time, monthsAhead int) error {
	if monthsAhead < 1 || monthsAhead > 24 {
		return fmt.Errorf("ledger partition horizon must be between 1 and 24 months")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin ledger partition maintenance: %w", err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, ledgerPartitionLockID); err != nil {
		return fmt.Errorf("lock ledger partition maintenance: %w", err)
	}
	monthStart := time.Date(now.UTC().Year(), now.UTC().Month(), 1, 0, 0, 0, 0, time.UTC)
	for offset := 1; offset <= monthsAhead; offset++ {
		from := monthStart.AddDate(0, offset, 0)
		to := from.AddDate(0, 1, 0)
		name := fmt.Sprintf("ledger_entries_%04d%02d", from.Year(), from.Month())
		statement := fmt.Sprintf(
			`CREATE TABLE IF NOT EXISTS %s PARTITION OF ledger_entries FOR VALUES FROM ('%s') TO ('%s')`,
			name,
			from.Format("2006-01-02T15:04:05Z07:00"),
			to.Format("2006-01-02T15:04:05Z07:00"),
		)
		if _, err = tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("create ledger partition %s: %w", name, err)
		}
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("commit ledger partition maintenance: %w", err)
	}
	return nil
}

func RunLedgerPartitionMaintenance(ctx context.Context, db *sql.DB) {
	ticker := time.NewTicker(24 * time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			maintenanceCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := EnsureFutureLedgerPartitions(maintenanceCtx, db, time.Now(), 12)
			cancel()
			if err != nil {
				log.Printf("maintain ledger partitions: %v", err)
			}
		}
	}
}

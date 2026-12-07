package domain

import "time"

type LedgerEntryType string

const (
	LedgerDebit  LedgerEntryType = "DEBIT"
	LedgerCredit LedgerEntryType = "CREDIT"
)

type LedgerEntry struct {
	ID            int64
	PostingID     string
	TransactionID string
	AccountID     string
	Type          LedgerEntryType
	AmountMinor   int64
	Currency      string
	CreatedAt     time.Time
}

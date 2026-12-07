package domain

import "time"

type ReconciliationJob struct {
	PaymentID           string
	ProviderID          string
	ProviderReferenceID string
	MerchantID          string
	Amount              int64
	Currency            string
	Attempts            int
	LeaseOwner          string
}

type Payment struct {
	ID                  string
	MerchantID          string
	ReferenceID         string
	IdempotencyKey      string
	RequestFingerprint  string
	Amount              int64
	Currency            string
	Mode                string
	ProviderID          string
	ProviderReferenceID string
	Status              PaymentStatus
	Version             int64
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

type PaymentStatus string

const (
	PaymentCreated    PaymentStatus = "CREATED"
	PaymentPending    PaymentStatus = "PENDING"
	PaymentProcessing PaymentStatus = "PROCESSING"
	PaymentUnknown    PaymentStatus = "UNKNOWN"
	PaymentCaptured   PaymentStatus = "CAPTURED"
	PaymentSuccess    PaymentStatus = PaymentCaptured
	PaymentFailed     PaymentStatus = "FAILED"
)

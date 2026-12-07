package domain

import "time"

type ProviderAttemptStatus string

const (
	AttemptInitiated ProviderAttemptStatus = "INITIATED"
	AttemptSuccess   ProviderAttemptStatus = "SUCCESS"
	AttemptFailed    ProviderAttemptStatus = "FAILED"
	AttemptUnknown   ProviderAttemptStatus = "UNKNOWN"
)

type ProviderAttempt struct {
	ID                  string
	PaymentID           string
	ProviderID          string
	ProviderReferenceID string
	IdempotencyKey      string
	Status              ProviderAttemptStatus
	AttemptNumber       int
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

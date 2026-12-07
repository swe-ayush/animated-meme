package domain

type ProviderStatus string

const (
	ProviderActive   ProviderStatus = "ACTIVE"
	ProviderInactive ProviderStatus = "INACTIVE"
)

type Provider struct {
	ID            string
	Name          string
	Status        ProviderStatus
	RoutingWeight int
}

type ProviderRoutingMetrics struct {
	SuccessRate float64
	ErrorRate   float64
	Outcomes    int64
}

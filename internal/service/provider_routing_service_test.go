package service

import (
	"testing"

	"payment-orch/internal/domain"
)

func TestSelectProviderExcludesInactiveAndZeroWeight(t *testing.T) {
	service := NewProviderRoutingService()
	providers := []domain.Provider{
		{ID: "inactive", Status: domain.ProviderInactive, RoutingWeight: 100},
		{ID: "zero", Status: domain.ProviderActive, RoutingWeight: 0},
		{ID: "eligible", Status: domain.ProviderActive, RoutingWeight: 3},
	}
	for range 100 {
		selected, err := service.SelectProvider(providers)
		if err != nil {
			t.Fatalf("SelectProvider() error = %v", err)
		}
		if selected.ID != "eligible" {
			t.Fatalf("selected ineligible provider %q", selected.ID)
		}
	}
}

func TestSelectProviderRequiresPositiveEligibleWeight(t *testing.T) {
	_, err := NewProviderRoutingService().SelectProvider([]domain.Provider{{Status: domain.ProviderActive, RoutingWeight: 0}})
	if err == nil {
		t.Fatal("SelectProvider() succeeded without an eligible provider")
	}
}

func TestSelectProviderFollowsConfiguredWeights(t *testing.T) {
	service := NewProviderRoutingService()
	providers := []domain.Provider{{ID: "weighted", Status: domain.ProviderActive, RoutingWeight: 3}, {ID: "small", Status: domain.ProviderActive, RoutingWeight: 1}}
	counts := map[string]int{}
	const samples = 20000
	for range samples {
		selected, err := service.SelectProvider(providers)
		if err != nil {
			t.Fatal(err)
		}
		counts[selected.ID]++
	}
	rate := float64(counts["weighted"]) / samples
	if rate < 0.71 || rate > 0.79 {
		t.Fatalf("weight 3:1 selected at %.3f; want about 0.75", rate)
	}
}

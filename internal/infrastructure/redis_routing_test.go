package infrastructure

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
)

func TestAdjustedWeight(t *testing.T) {
	cases := []struct {
		name                     string
		base, success, unhealthy int
		want                     int
	}{
		{"no traffic keeps the configured weight", 50, 0, 0, 50},
		{"healthy provider keeps its weight", 50, 200, 0, 50},
		{"one early failure has a small effect", 50, 0, 1, 41},
		{"half failing loses about half", 50, 100, 100, 25},
		{"dead provider keeps only probe traffic", 50, 0, 500, 5},
		{"small weights stay routable", 1, 0, 500, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := adjustedWeight(tc.base, tc.success, tc.unhealthy); got != tc.want {
				t.Fatalf("adjustedWeight(%d,%d,%d)=%d; want %d", tc.base, tc.success, tc.unhealthy, got, tc.want)
			}
		})
	}
}

func TestTimeoutsReduceRoutingWeight(t *testing.T) {
	address := os.Getenv("REDIS_TEST_ADDR")
	if address == "" {
		t.Skip("set REDIS_TEST_ADDR to run Redis integration tests")
	}
	ctx := context.Background()
	healthy, timingOut := uuid.NewString(), uuid.NewString()
	t.Cleanup(func() { _, _ = redisCommand(ctx, address, "HDEL", routingWeightsKey, healthy, timingOut) })
	for range 50 {
		if err := RedisRecordOutcome(ctx, address, healthy, "SUCCESS"); err != nil {
			t.Fatal(err)
		}
		if err := RedisRecordOutcome(ctx, address, timingOut, "UNKNOWN"); err != nil {
			t.Fatal(err)
		}
	}
	if err := RedisAggregateOutcomes(ctx, address, 2048); err != nil {
		t.Fatal(err)
	}
	weights, err := RedisRoutingWeights(ctx, address, map[string]int{healthy: 50, timingOut: 50})
	if err != nil {
		t.Fatal(err)
	}
	if weights[healthy] != 50 || weights[timingOut] != 5 {
		t.Fatalf("healthy=%d timing out=%d; want 50 and 5", weights[healthy], weights[timingOut])
	}
	metrics, err := RedisProviderMetrics(ctx, address)
	if err != nil {
		t.Fatal(err)
	}
	if metrics[timingOut].ErrorRate != 100 {
		t.Fatalf("timing out provider error rate=%v; want 100", metrics[timingOut].ErrorRate)
	}
}

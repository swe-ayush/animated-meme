package provider

type MockStripe struct{ *mockAdapter }

var _ Provider = (*MockStripe)(nil)
var _ StatusChecker = (*MockStripe)(nil)

func NewMockStripe(behavior ...MockBehavior) *MockStripe {
	return &MockStripe{mockAdapter: newMockAdapter("STRIPE", "stripe_", behavior)}
}

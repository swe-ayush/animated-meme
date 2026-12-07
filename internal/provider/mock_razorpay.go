package provider

type MockRazorpay struct{ *mockAdapter }

var _ Provider = (*MockRazorpay)(nil)
var _ StatusChecker = (*MockRazorpay)(nil)

func NewMockRazorpay(behavior ...MockBehavior) *MockRazorpay {
	return &MockRazorpay{mockAdapter: newMockAdapter("RAZORPAY", "rzp_", behavior)}
}

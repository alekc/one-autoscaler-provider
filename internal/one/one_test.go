package one

import "testing"

func TestVMStateHelpers(t *testing.T) {
	cases := []struct {
		name        string
		vm          VM
		failed, end bool
	}{
		{"running", VM{State: StateActive, LCMState: LCMRunning}, false, false},
		{"boot failure", VM{State: StateActive, LCMState: 36}, true, false},
		{"cloning failure", VM{State: StateCloningFailure}, true, false},
		{"unknown is not a failure", VM{State: StateActive, LCMState: LCMUnknown}, false, false},
		{"boot unknown is not a failure", VM{State: StateActive, LCMState: LCMBootUnknown}, false, false},
		{"shutdown", VM{State: StateActive, LCMState: LCMShutdown}, false, true},
		{"shutdown poweroff", VM{State: StateActive, LCMState: LCMShutdownOff}, false, false},
		{"done", VM{State: StateDone}, false, true},
		{"hold with stale lcm", VM{State: StateHold, LCMState: 36}, false, false},
	}
	for _, c := range cases {
		if got := c.vm.InFailure(); got != c.failed {
			t.Errorf("%s: InFailure = %v", c.name, got)
		}
		if got := c.vm.Terminating(); got != c.end {
			t.Errorf("%s: Terminating = %v", c.name, got)
		}
	}
}

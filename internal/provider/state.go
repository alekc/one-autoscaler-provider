package provider

import (
	"time"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	pb "github.com/alekc/one-autoscaler-provider/proto"
)

// Error classes, as in cluster-autoscaler's cloudprovider package.
const (
	errClassOutOfResources = 1
	errClassOther          = 99
)

// failedWithinWindow reports a VM in a failure state that is young enough
// to be a failed provision. An older one is a running node that broke.
func (c *Config) failedWithinWindow(v one.VM, now time.Time) bool {
	return v.InFailure() && now.Sub(v.Created) <= c.ProvisionErrorWindow
}

// instanceStatus maps a VM to the status cluster-autoscaler expects. deleting
// is set for a VM this server already asked OpenNebula to terminate.
//
// Error info makes cluster-autoscaler delete the instance, so only a VM that
// never became a node gets it (see failedWithinWindow and PlacementTimeout).
func (c *Config) instanceStatus(v one.VM, deleting bool, now time.Time) *pb.InstanceStatus {
	st := func(s pb.InstanceStatus_InstanceState) *pb.InstanceStatus {
		return &pb.InstanceStatus{InstanceState: s}
	}
	if deleting || v.Terminating() {
		return st(pb.InstanceStatus_instanceDeleting)
	}
	if c.failedWithinWindow(v, now) {
		return failedStatus(errClassOther, "one-vm-failure",
			"VM entered a failure state while being provisioned")
	}
	age := now.Sub(v.Created)
	// A VM older than the window was a node once (recreated or resumed).
	stuck := age > c.PlacementTimeout && age <= c.ProvisionErrorWindow
	switch v.State {
	case one.StatePending:
		if stuck {
			return failedStatus(errClassOutOfResources, "one-placement-timeout",
				"VM stayed PENDING longer than the placement timeout")
		}
		return st(pb.InstanceStatus_instanceCreating)
	case one.StateHold:
		if stuck {
			return failedStatus(errClassOther, "one-stuck-on-hold",
				"VM stayed on HOLD longer than the placement timeout")
		}
		return st(pb.InstanceStatus_instanceCreating)
	case one.StateInit:
		return st(pb.InstanceStatus_instanceCreating)
	case one.StateActive:
		if v.LCMState == one.LCMProlog || v.LCMState == one.LCMBoot ||
			v.LCMState == 0 {
			return st(pb.InstanceStatus_instanceCreating)
		}
	}
	return st(pb.InstanceStatus_instanceRunning)
}

// failedStatus is a creating instance with error info.
func failedStatus(class int32, code, msg string) *pb.InstanceStatus {
	return &pb.InstanceStatus{
		InstanceState: pb.InstanceStatus_instanceCreating,
		ErrorInfo: &pb.InstanceErrorInfo{
			ErrorCode: code, ErrorMessage: msg, InstanceErrorClass: class,
		},
	}
}

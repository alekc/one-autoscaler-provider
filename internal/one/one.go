// Package one is the narrow view of OpenNebula the provider needs.
package one

import (
	"context"
	"errors"
	"net/netip"
	"time"
)

// ErrNotFound means the VM does not exist.
var ErrNotFound = errors.New("vm not found")

// Raw OpenNebula VM states and LCM states, as the XML-RPC API reports them.
const (
	StateInit    = 0
	StatePending = 1
	StateHold    = 2
	StateActive  = 3
	StateDone    = 6
	// StateCloningFailure is the VM state CLONING_FAILURE.
	StateCloningFailure = 11

	LCMProlog      = 1
	LCMBoot        = 2
	LCMRunning     = 3
	LCMEpilog      = 11
	LCMShutdown    = 12
	LCMUnknown     = 16
	LCMShutdownOff = 18
	LCMCleanupDel  = 23
	LCMShutdownUnd = 29
	LCMEpilogUnd   = 30
	LCMBootUnknown = 19
)

// lcmFailures are the *_FAILURE LCM states of OpenNebula 7.0.
var lcmFailures = map[int]bool{
	36: true, 37: true, 38: true, 39: true, 40: true, 41: true, 42: true,
	44: true, 46: true, 47: true, 48: true, 49: true, 50: true, 61: true,
}

// lcmTerminating are LCM states of a VM on its way out. SHUTDOWN_POWEROFF is
// not one of them: the VM ends up powered off, not destroyed.
var lcmTerminating = map[int]bool{
	LCMEpilog: true, LCMShutdown: true,
	LCMCleanupDel: true, LCMShutdownUnd: true, LCMEpilogUnd: true,
}

// VM is the subset of a virtual machine the provider reads.
type VM struct {
	ID       int
	UID      int
	Name     string
	State    int
	LCMState int
	Created  time.Time
	// Started is the RSTIME of the latest history record, when the VM last
	// began running on a host; zero before it was ever deployed.
	Started time.Time
	// IPs are the addresses of every NIC (IP, IP6, IP6_GLOBAL, IP6_ULA).
	IPs []netip.Addr
}

// InFailure reports a *_FAILURE LCM state or the CLONING_FAILURE VM state.
// UNKNOWN and BOOT_UNKNOWN are not failures: the VM may be running fine.
func (v VM) InFailure() bool {
	if v.State == StateCloningFailure {
		return true
	}
	return v.State == StateActive && lcmFailures[v.LCMState]
}

// Terminating reports a VM that is done or being shut down.
func (v VM) Terminating() bool {
	if v.State == StateDone {
		return true
	}
	return v.State == StateActive && lcmTerminating[v.LCMState]
}

// Client is everything the provider asks of OpenNebula.
type Client interface {
	// UserID returns the id of the connected user.
	UserID(ctx context.Context) (int, error)
	// Allocate creates a VM from template text, on hold when hold is set.
	Allocate(ctx context.Context, template string, hold bool) (int, error)
	// UpdateContext merges the given CONTEXT into a VM that has one
	// (updateconf, merge mode). Allowed on HOLD and PENDING VMs.
	UpdateContext(ctx context.Context, id int, contextTpl string) error
	// Release moves a VM out of HOLD.
	Release(ctx context.Context, id int) error
	// Info returns one VM, or ErrNotFound.
	Info(ctx context.Context, id int) (VM, error)
	// ListMine returns every non-DONE VM owned by the connected user.
	ListMine(ctx context.Context) ([]VM, error)
	// TerminateHard destroys a VM. A missing VM is ErrNotFound.
	TerminateHard(ctx context.Context, id int) error
	// UsedLeases returns the used lease count of a virtual network.
	UsedLeases(ctx context.Context, vnetID int) (int, error)
}

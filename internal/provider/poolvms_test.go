package provider

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/alekc/one-autoscaler-provider/internal/one"
)

func TestPoolVMsByName(t *testing.T) {
	e := newEnv(t)
	name := testPrefix + "abc123"
	if vms, fresh := e.s.PoolVMsByName(name); fresh || len(vms) != 0 {
		t.Fatalf("before any listing: %v %v", vms, fresh)
	}
	a := e.f.Add(testUID, name, one.StateActive, one.LCMRunning)
	ip := netip.MustParseAddr("192.0.2.10")
	e.f.SetIPs(a, ip)
	e.f.Add(testUID, testPrefix+"other1", one.StateActive, one.LCMRunning)
	e.f.Add(testUID, "foreign-abc123", one.StateActive, one.LCMRunning)
	e.refresh()
	calls := e.f.Count("list")

	vms, fresh := e.s.PoolVMsByName(name)
	if !fresh || len(vms) != 1 || vms[0].ID != a || len(vms[0].IPs) != 1 || vms[0].IPs[0] != ip {
		t.Fatalf("one match: %+v fresh %v", vms, fresh)
	}
	// The caller gets a copy.
	vms[0].IPs[0] = netip.MustParseAddr("198.51.100.1")
	if again, _ := e.s.PoolVMsByName(name); again[0].IPs[0] != ip {
		t.Fatal("PoolVMsByName returned the snapshot's own slice")
	}

	b := e.f.Add(testUID, name, one.StatePending, 0)
	e.refresh()
	if vms, _ := e.s.PoolVMsByName(name); len(vms) != 2 || vms[0].ID != a || vms[1].ID != b {
		t.Fatalf("duplicate names: %+v", vms)
	}
	if got := e.f.Count("list"); got != calls+1 {
		t.Fatalf("PoolVMsByName listed VMs itself: %d list calls, want %d", got, calls+1)
	}

	// A tolerated failure keeps it fresh until StaleBound passes.
	e.now = e.now.Add(time.Minute)
	e.f.FailNext("list", errors.New("down"))
	e.refresh()
	if _, fresh := e.s.PoolVMsByName(name); !fresh {
		t.Fatal("one minute old listing must be fresh")
	}
	e.now = e.now.Add(time.Minute + time.Second)
	if vms, fresh := e.s.PoolVMsByName(name); fresh || len(vms) != 2 {
		t.Fatalf("stale listing: fresh %v, %d vms", fresh, len(vms))
	}
}

// A VM this server terminated is still in the snapshot until the next
// listing; it must not look ACTIVE, and still counts for duplicate names.
func TestPoolVMsByNameMarksTerminated(t *testing.T) {
	e := newEnv(t)
	name := testPrefix + "abc123"
	a := e.f.Add(testUID, name, one.StateActive, one.LCMRunning)
	b := e.f.Add(testUID, name, one.StateActive, one.LCMRunning)
	e.f.SetIPs(a, netip.MustParseAddr("192.0.2.10"))
	e.refresh()
	if err := e.deleteNodes(node(instanceID(a), name)); err != nil {
		t.Fatal(err)
	}
	if e.f.Has(a) {
		t.Fatal("fake did not terminate the VM")
	}
	vms, fresh := e.s.PoolVMsByName(name)
	if !fresh || len(vms) != 2 {
		t.Fatalf("before the next listing: %+v fresh %v", vms, fresh)
	}
	if vms[0].ID != a || vms[0].State != one.StateDone || !vms[0].Terminating() {
		t.Fatalf("terminated VM returned as %+v", vms[0])
	}
	if vms[1].ID != b || vms[1].State != one.StateActive {
		t.Fatalf("other VM returned as %+v", vms[1])
	}
	e.refresh()
	if vms, _ := e.s.PoolVMsByName(name); len(vms) != 1 || vms[0].ID != b {
		t.Fatalf("after the next listing: %+v", vms)
	}
}

// The terminate mark outlives deletingBound while the snapshot is still fresh.
func TestPoolVMsByNameTerminatedPastDeletingBound(t *testing.T) {
	e := newEnv(t)
	e.s.cfg.StaleBound = deletingBound + 5*time.Minute
	name := testPrefix + "abc123"
	a := e.f.Add(testUID, name, one.StateActive, one.LCMRunning)
	e.refresh()
	if err := e.deleteNodes(node(instanceID(a), name)); err != nil {
		t.Fatal(err)
	}
	e.now = e.now.Add(deletingBound + time.Minute)
	vms, fresh := e.s.PoolVMsByName(name)
	if !fresh || len(vms) != 1 || vms[0].State != one.StateDone {
		t.Fatalf("past deletingBound: %+v fresh %v", vms, fresh)
	}
}

// The snapshot is dated when ListMine returns: a slow lease lookup after it
// must not make the listing look newer than it is.
func TestListingDatedBeforeLeaseLookup(t *testing.T) {
	e := newEnv(t)
	name := testPrefix + "abc123"
	e.f.Add(testUID, name, one.StateActive, one.LCMRunning)
	listedAt := e.now
	e.f.Hook = func(_ context.Context, op string) error {
		if op == "leases" {
			e.now = e.now.Add(3 * time.Minute)
		}
		return nil
	}
	e.sync()
	if _, at, _ := e.s.Misses(); !at.Equal(listedAt) {
		t.Fatalf("refreshedAt = %v, want the listing time %v", at, listedAt)
	}
	if _, fresh := e.s.PoolVMsByName(name); fresh {
		t.Fatal("a listing 3m old must be stale with a 2m bound")
	}
}

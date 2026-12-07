package provider

import (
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

package provider

import (
	"errors"
	"testing"
	"time"

	"github.com/alekc/one-autoscaler-provider/internal/one"
)

func (e *env) misses() map[int]int {
	_, _, m := e.s.Misses()
	return m
}

func TestEveryListingCountsMisses(t *testing.T) {
	e := newEnv(t)
	if seq, _, _ := e.s.Misses(); seq != 0 {
		t.Fatalf("seq before any listing = %d", seq)
	}
	vm := e.f.Add(testUID, testPrefix+"aaa111", one.StateActive, one.LCMRunning)
	e.s.Watch([]int{vm, 9001})
	e.refresh()
	e.sync()
	e.refresh()
	if m := e.misses(); m[vm] != 0 || m[9001] != 3 {
		t.Fatalf("after three listings: %v", m)
	}
	// Re-watching keeps the counts of ids that stay; others are dropped.
	e.s.Watch([]int{9001, 9002})
	if m := e.misses(); m[9001] != 3 || m[9002] != 0 || len(m) != 2 {
		t.Fatalf("after re-watch: %v", m)
	}
	if seq, at, _ := e.s.Misses(); seq != 3 || !at.Equal(e.now) {
		t.Fatalf("seq %d at %v", seq, at)
	}
}

// The raw listing decides presence: a VM of the user without the prefix, or
// created here and not listed yet, is not gone; a DONE one is.
func TestMissesUseTheRawListing(t *testing.T) {
	e := newEnv(t)
	renamed := e.f.Add(testUID, "renamed-by-hand", one.StateActive, one.LCMRunning)
	done := e.f.Add(testUID, testPrefix+"ddd444", one.StateDone, 0)
	other := e.f.Add(999, testPrefix+"eee555", one.StateActive, one.LCMRunning)
	e.s.Watch([]int{renamed, done, other})
	e.refresh()
	e.refresh()
	m := e.misses()
	if m[renamed] != 0 || m[done] != 2 || m[other] != 2 {
		t.Fatalf("misses = %v (renamed %d done %d other %d)", m, renamed, done, other)
	}
	// A VM created here and not listed yet is present too.
	const local = 7001
	e.s.mu.Lock()
	e.s.local[local] = one.VM{ID: local, UID: testUID, Name: testPrefix + "fff666",
		State: one.StateHold, Created: e.now}
	e.s.mu.Unlock()
	e.s.Watch([]int{local})
	e.refresh()
	if m := e.misses(); m[local] != 0 {
		t.Fatalf("local VM counted as missing: %v", m)
	}
}

func TestFailedListingResetsMisses(t *testing.T) {
	e := newEnv(t)
	e.s.Watch([]int{9001})
	e.refresh()
	e.refresh()
	e.f.FailNext("list", errors.New("down"))
	e.now = e.now.Add(time.Second)
	e.refresh() // tolerated: served from the snapshot
	if m := e.misses(); m[9001] != 0 {
		t.Fatalf("a failed listing kept the streak: %v", m)
	}
	e.refresh()
	e.refresh()
	e.s.ResetMisses()
	if m := e.misses(); m[9001] != 0 {
		t.Fatalf("ResetMisses: %v", m)
	}
}

package provider

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	pb "github.com/alekc/one-autoscaler-provider/proto"
)

// placeholders returns the failed-provision instances NodeGroupNodes lists.
func (e *env) placeholders() []*pb.Instance {
	e.t.Helper()
	r, err := e.s.NodeGroupNodes(context.Background(), &pb.NodeGroupNodesRequest{Id: testGroup})
	if err != nil {
		e.t.Fatal(err)
	}
	var out []*pb.Instance
	for _, in := range r.Instances {
		if strings.HasPrefix(in.Id, "one://failed-") {
			out = append(out, in)
		}
	}
	return out
}

// failOneAllocation runs one request through a worker whose Allocate fails.
func (e *env) failOneAllocation() {
	e.t.Helper()
	e.f.FailNext("allocate", errors.New("quota exceeded"))
	if err := e.increase(1); err != nil {
		e.t.Fatal(err)
	}
	e.waitIdle()
}

func TestAllocateFailureBecomesPlaceholder(t *testing.T) {
	e := newEnv(t)
	e.startWorker()
	e.failOneAllocation()
	if got := e.target(); got != 1 {
		t.Fatalf("target = %d, want 1: the failed request still counts", got)
	}
	ph := e.placeholders()
	if len(ph) != 1 {
		t.Fatalf("placeholders = %v", ph)
	}
	st := ph[0].Status
	if st.InstanceState != pb.InstanceStatus_instanceCreating || st.ErrorInfo == nil ||
		st.ErrorInfo.InstanceErrorClass != errClassOutOfResources ||
		st.ErrorInfo.ErrorCode == "" || !strings.Contains(st.ErrorInfo.ErrorMessage, "quota exceeded") {
		t.Fatalf("status = %v", st)
	}
	if n := len(e.f.All()); n != 0 {
		t.Fatalf("%d VMs, want none", n)
	}
	if v := gaugeValue(t, e.s.m.Placeholders); v != 1 {
		t.Fatalf("failed_provisions = %v", v)
	}
	g := e.forNode(node(ph[0].Id, ph[0].Id))
	if g != testGroup {
		t.Fatalf("placeholder belongs to group %q", g)
	}
}

func TestDeleteNodesRemovesPlaceholders(t *testing.T) {
	e := newEnv(t)
	e.startWorker()
	e.failOneAllocation()
	e.failOneAllocation()
	member := e.f.Add(testUID, testPrefix+"aaa111", one.StateActive, one.LCMRunning)
	e.refresh()
	ph := e.placeholders()
	if len(ph) != 2 || e.target() != 3 {
		t.Fatalf("placeholders %v, target %d", ph, e.target())
	}
	if err := e.deleteNodes(node(ph[0].Id, ph[0].Id), node(ph[0].Id, ph[0].Id)); err != nil {
		t.Fatal(err)
	}
	if err := e.deleteNodes(node(ph[0].Id, ph[0].Id)); err != nil {
		t.Fatalf("a placeholder already gone must succeed: %v", err)
	}
	if got := e.target(); got != 2 {
		t.Fatalf("target = %d, want 2", got)
	}
	if err := e.deleteNodes(node(ph[1].Id, ph[1].Id), node(instanceID(member), "")); err != nil {
		t.Fatal(err)
	}
	if got := e.target(); got != 0 || len(e.placeholders()) != 0 {
		t.Fatalf("target = %d, placeholders %v", got, e.placeholders())
	}
	if n := e.f.Count("terminate"); n != 1 {
		t.Fatalf("terminate called %d times: placeholders have no VM", n)
	}
	for _, bad := range []string{"one://failed-0", "one://failed-x", "one://failed-01"} {
		if err := e.deleteNodes(node(bad, bad)); code(err) != codes.FailedPrecondition {
			t.Errorf("%s: %v", bad, err)
		}
	}
}

func TestPlaceholderIDsAreMonotonic(t *testing.T) {
	e := newEnv(t)
	e.startWorker()
	e.failOneAllocation()
	first := e.placeholders()[0].Id
	if err := e.deleteNodes(node(first, first)); err != nil {
		t.Fatal(err)
	}
	e.failOneAllocation()
	second := e.placeholders()[0].Id
	if first == second {
		t.Fatalf("id %s reused", first)
	}
}

func TestDecreaseCancelsQueuedThenPlaceholders(t *testing.T) {
	var hold atomic.Bool
	reached := make(chan struct{}, 1)
	release := make(chan struct{})
	e := newEnvCfg(t, func(_ *Config, f *one.Fake) {
		f.Hook = func(ctx context.Context, op string) error {
			if op != "allocate" || !hold.Load() {
				return nil
			}
			reached <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		}
	})
	e.f.Add(testUID, testPrefix+"run111", one.StateActive, one.LCMRunning)
	e.refresh()
	e.startWorker()
	e.failOneAllocation() // one placeholder
	hold.Store(true)
	if err := e.increase(2); err != nil { // one in flight, one queued
		t.Fatal(err)
	}
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not pick up the request")
	}
	if got := e.target(); got != 4 {
		t.Fatalf("target = %d, want member + placeholder + inflight + queued", got)
	}
	if err := e.decrease(-3); code(err) != codes.FailedPrecondition {
		t.Fatalf("beyond queued + placeholders: %v", err)
	}
	if got := e.target(); got != 4 || len(e.placeholders()) != 1 {
		t.Fatalf("a refused decrease changed state: target %d", got)
	}
	if err := e.decrease(-2); err != nil {
		t.Fatal(err)
	}
	if got := e.target(); got != 2 || len(e.placeholders()) != 0 {
		t.Fatalf("target = %d, placeholders %v", got, e.placeholders())
	}
	if err := e.decrease(-1); code(err) != codes.FailedPrecondition {
		t.Fatalf("nothing left to cancel: %v", err)
	}
	close(release)
	e.waitIdle()
	if e.f.Count("terminate") != 0 {
		t.Fatal("decrease terminated a VM")
	}
}

func TestPlaceholderExpires(t *testing.T) {
	e := newEnv(t)
	e.startWorker()
	e.failOneAllocation()
	e.now = e.now.Add(placeholderTTL - time.Minute)
	e.refresh()
	if len(e.placeholders()) != 1 {
		t.Fatal("expired too early")
	}
	e.now = e.now.Add(2 * time.Minute)
	e.refresh()
	if len(e.placeholders()) != 0 || e.target() != 0 {
		t.Fatalf("placeholder survived: target %d", e.target())
	}
	if v := counterValue(t, e.s.m.PlaceholderExpiries); v != 1 {
		t.Fatalf("expiries = %v", v)
	}
}

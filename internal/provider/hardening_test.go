package provider

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/grpc/codes"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	pb "github.com/alekc/one-autoscaler-provider/proto"
)

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

func (e *env) decrease(d int32) error {
	_, err := e.s.NodeGroupDecreaseTargetSize(context.Background(),
		&pb.NodeGroupDecreaseTargetSizeRequest{Id: testGroup, Delta: d})
	return err
}

func TestParseProviderID(t *testing.T) {
	ok := map[string]int{"one://0": 0, "one://1": 1, "one://4242": 4242}
	for in, want := range ok {
		if got, good := parseProviderID(in); !good || got != want {
			t.Errorf("%q: got %d %v", in, got, good)
		}
	}
	for _, in := range []string{
		"", "one://", "one://-1", "one://+5", "one://007", "one://1.5",
		"one://99999999999", "one://failed-3", "aws:///x", "ONE://1", "one://1 ",
	} {
		if got, good := parseProviderID(in); good {
			t.Errorf("%q: accepted as %d", in, got)
		}
	}
}

func TestIncreaseIsAllOrNothing(t *testing.T) {
	e := newEnv(t)
	if err := e.increase(math.MaxInt32); code(err) != codes.InvalidArgument {
		t.Fatalf("huge delta: %v", err)
	}
	if err := e.increase(5); err != nil {
		t.Fatal(err)
	}
	if err := e.increase(1); code(err) != codes.InvalidArgument {
		t.Fatalf("beyond max: %v", err)
	}
	if got := e.target(); got != 5 {
		t.Fatalf("target = %d, want 5 (the refused request left no trace)", got)
	}
	e.startWorker()
	e.waitIdle()
	if n := len(e.f.All()); n != 5 {
		t.Fatalf("%d VMs, want 5", n)
	}
}

func TestWorkerWakesForEveryRequest(t *testing.T) {
	e := newEnv(t)
	e.startWorker()
	for i := 1; i <= 3; i++ {
		if err := e.increase(1); err != nil {
			t.Fatal(err)
		}
		e.waitIdle()
		if n := len(e.f.All()); n != i {
			t.Fatalf("after request %d: %d VMs", i, n)
		}
	}
}

func TestCancelledRequestsDoNotBlockTheQueue(t *testing.T) {
	e := newEnv(t)
	for i := 0; i < 4; i++ {
		if err := e.increase(1); err != nil {
			t.Fatal(err)
		}
		if err := e.decrease(-1); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.increase(5); err != nil {
		t.Fatalf("a full group of requests must fit after cancels: %v", err)
	}
	e.startWorker()
	e.waitIdle()
	if n := len(e.f.All()); n != 5 {
		t.Fatalf("%d VMs, want 5", n)
	}
}

func TestInflightIsNotCountedTwice(t *testing.T) {
	e := newEnv(t)
	reached := make(chan struct{}, 1)
	release := make(chan struct{})
	e.f.Hook = func(ctx context.Context, op string) error {
		if op != "update" {
			return nil
		}
		reached <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	}
	e.startWorker()
	if err := e.increase(1); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never reached the context update")
	}
	e.refresh() // lists the HOLD VM while the worker still works on it
	if got := e.target(); got != 1 {
		t.Fatalf("target = %d, want 1 (VM listed and in flight)", got)
	}
	close(release)
	e.waitIdle()
	if got := e.target(); got != 1 {
		t.Fatalf("target = %d, want 1", got)
	}
}

func TestDecreaseDeltaOverflow(t *testing.T) {
	e := newEnv(t)
	if err := e.increase(2); err != nil {
		t.Fatal(err)
	}
	if err := e.decrease(math.MinInt32); code(err) != codes.FailedPrecondition {
		t.Fatalf("MinInt32: %v", err)
	}
	if got := e.target(); got != 2 {
		t.Fatalf("target = %d, want 2", got)
	}
}

func TestExpiredContextIsHonoured(t *testing.T) {
	e := newEnv(t)
	member := e.f.Add(testUID, testPrefix+"aaa111", one.StateActive, one.LCMRunning)
	e.refresh()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := e.s.NodeGroupIncreaseSize(ctx, &pb.NodeGroupIncreaseSizeRequest{Id: testGroup, Delta: 1})
	if code(err) != codes.Canceled {
		t.Errorf("increase: %v", err)
	}
	_, err = e.s.NodeGroupDeleteNodes(ctx, &pb.NodeGroupDeleteNodesRequest{
		Id: testGroup, Nodes: []*pb.ExternalGrpcNode{node(instanceID(member), "")}})
	if code(err) != codes.Canceled {
		t.Errorf("delete: %v", err)
	}
	_, err = e.s.NodeGroupDecreaseTargetSize(ctx, &pb.NodeGroupDecreaseTargetSizeRequest{Id: testGroup, Delta: -1})
	if code(err) != codes.Canceled {
		t.Errorf("decrease: %v", err)
	}
	if got := e.target(); got != 1 || !e.f.Has(member) {
		t.Fatalf("an expired request changed state: target %d", got)
	}
}

func TestDeleteSkipsTerminatingAndDedups(t *testing.T) {
	e := newEnv(t)
	ending := e.f.Add(testUID, testPrefix+"end111", one.StateActive, one.LCMEpilog)
	live := e.f.Add(testUID, testPrefix+"liv222", one.StateActive, one.LCMRunning)
	e.refresh()
	if err := e.deleteNodes(node(instanceID(ending), "")); err != nil {
		t.Fatalf("terminating VM: %v", err)
	}
	if n := e.f.Count("terminate"); n != 0 {
		t.Fatalf("terminate called %d times for a VM on its way out", n)
	}
	n := node(instanceID(live), "")
	if err := e.deleteNodes(n, n, node(instanceID(live), "other-name")); err != nil {
		t.Fatal(err)
	}
	if n := e.f.Count("terminate"); n != 1 {
		t.Fatalf("terminate called %d times for one VM listed 3 times", n)
	}
}

func TestDeletingEntryExpires(t *testing.T) {
	e := newEnv(t)
	e.f.KeepOnTerminate = true
	m := e.f.Add(testUID, testPrefix+"stk111", one.StateActive, one.LCMRunning)
	e.refresh()
	if err := e.deleteNodes(node(instanceID(m), "")); err != nil {
		t.Fatal(err)
	}
	e.refresh()
	if got := e.target(); got != 0 {
		t.Fatalf("target = %d right after terminate, want 0", got)
	}
	if err := e.deleteNodes(node(instanceID(m), "")); err != nil || e.f.Count("terminate") != 1 {
		t.Fatalf("retry inside the bound must be a no-op: %v, %d calls", err, e.f.Count("terminate"))
	}
	e.now = e.now.Add(deletingBound + time.Minute)
	e.refresh()
	if got := e.target(); got != 1 {
		t.Fatalf("target = %d, want 1: a VM that survived terminate is a member again", got)
	}
	if err := e.deleteNodes(node(instanceID(m), "")); err != nil {
		t.Fatal(err)
	}
	if n := e.f.Count("terminate"); n != 2 {
		t.Fatalf("terminate called %d times, want a retry (2)", n)
	}
}

func TestDeleteRechecksTheVMBeforeTerminating(t *testing.T) {
	e := newEnv(t)
	m := e.f.Add(testUID, testPrefix+"aaa111", one.StateActive, one.LCMRunning)
	e.refresh()
	e.f.SetName(m, "renamed-by-someone")
	if err := e.deleteNodes(node(instanceID(m), "")); code(err) != codes.FailedPrecondition {
		t.Fatalf("renamed VM: %v", err)
	}
	if e.f.Count("terminate") != 0 || !e.f.Has(m) {
		t.Fatal("a VM that left the group was terminated")
	}
	e.f.SetName(m, testPrefix+"aaa111")
	e.f.FailNext("info", errors.New("rpc down"))
	if err := e.deleteNodes(node(instanceID(m), "")); code(err) != codes.Unavailable {
		t.Fatalf("info failure: %v", err)
	}
	if e.f.Count("terminate") != 0 {
		t.Fatal("terminated without a successful re-check")
	}
}

func TestLeaseFailureDoesNotFailTheListing(t *testing.T) {
	e := newEnv(t)
	e.f.Add(testUID, testPrefix+"aaa111", one.StateActive, one.LCMRunning)
	e.f.Leases = 4
	e.sync()
	if v := gaugeValue(t, e.s.m.OrphanLeases); v != 3 {
		t.Fatalf("orphan leases = %v, want 3", v)
	}
	e.f.Add(testUID, testPrefix+"bbb222", one.StateActive, one.LCMRunning)
	e.f.FailNext("leases", errors.New("vnet info failed"))
	e.sync()
	if got := e.target(); got != 2 {
		t.Fatalf("membership not refreshed, target = %d", got)
	}
	if v := gaugeValue(t, e.s.m.OrphanLeases); v != 3 {
		t.Fatalf("orphan leases = %v, want the previous 3 kept", v)
	}
	if v := counterValue(t, e.s.m.LeaseErrors); v != 1 {
		t.Fatalf("lease errors = %v, want 1", v)
	}
}

func TestRefreshRPCIsBoundedAndFallsBack(t *testing.T) {
	var slow atomic.Bool
	e := newEnvCfg(t, func(c *Config, f *one.Fake) {
		c.RefreshRPCTimeout = 50 * time.Millisecond
		f.Hook = func(ctx context.Context, op string) error {
			if op != "list" || !slow.Load() {
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Second):
				return nil
			}
		}
	})
	e.f.Add(testUID, testPrefix+"aaa111", one.StateActive, one.LCMRunning)
	e.refresh()
	slow.Store(true)
	start := time.Now()
	if _, err := e.s.Refresh(context.Background(), &pb.RefreshRequest{}); err != nil {
		t.Fatalf("a slow listing inside the stale bound must fall back: %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Refresh took %s, must stay under the RPC budget", d)
	}
	if got := e.target(); got != 1 {
		t.Fatalf("snapshot lost, target = %d", got)
	}
	e.now = e.now.Add(e.s.cfg.StaleBound + time.Minute)
	if _, err := e.s.Refresh(context.Background(), &pb.RefreshRequest{}); code(err) != codes.Unavailable {
		t.Fatalf("beyond the stale bound: %v", err)
	}
}

func TestRefreshesAreSerialised(t *testing.T) {
	var active, peak atomic.Int32
	e := newEnvCfg(t, func(_ *Config, f *one.Fake) {
		f.Hook = func(ctx context.Context, op string) error {
			if op != "list" {
				return nil
			}
			n := active.Add(1)
			defer active.Add(-1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			select {
			case <-time.After(20 * time.Millisecond):
			case <-ctx.Done():
			}
			return nil
		}
	})
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = e.s.Sync(context.Background())
		}()
	}
	wg.Wait()
	if p := peak.Load(); p != 1 {
		t.Fatalf("%d listings ran at once, want 1", p)
	}
}

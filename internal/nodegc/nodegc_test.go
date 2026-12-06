package nodegc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	"github.com/alekc/one-autoscaler-provider/internal/provider"
)

const prefix = "pool-a-"

// fakeVMs mimics provider.Server's miss counting; the test drives listings.
type fakeVMs struct {
	seq    uint64
	at     time.Time
	misses map[int]int
	calls  int
	// hook runs inside the Misses call numbered hookAt.
	hook   func()
	hookAt int
}

func (f *fakeVMs) Watch(ids []int) {
	next := map[int]int{}
	for _, id := range ids {
		next[id] = f.misses[id]
	}
	f.misses = next
}

func (f *fakeVMs) Misses() (uint64, time.Time, map[int]int) {
	f.calls++
	if f.hook != nil && f.calls == f.hookAt {
		f.hook()
	}
	out := map[int]int{}
	for id, n := range f.misses {
		out[id] = n
	}
	return f.seq, f.at, out
}

func (f *fakeVMs) ResetMisses() {
	for id := range f.misses {
		f.misses[id] = 0
	}
}

// list records one successful listing taken at t in which present exist.
func (f *fakeVMs) list(t time.Time, present ...int) {
	f.seq++
	f.at = t
	seen := map[int]bool{}
	for _, id := range present {
		seen[id] = true
	}
	for id := range f.misses {
		if seen[id] {
			f.misses[id] = 0
		} else {
			f.misses[id]++
		}
	}
}

// onRevalidate runs fn in the second Misses call of the next pass.
func (f *fakeVMs) onRevalidate(fn func()) {
	f.hook, f.hookAt = fn, f.calls+2
}

type env struct {
	t       *testing.T
	cs      *fake.Clientset
	c       *Collector
	vms     *fakeVMs
	now     time.Time
	deletes []metav1.DeleteOptions
}

func newEnv(t *testing.T, nodes ...*corev1.Node) *env {
	t.Helper()
	objs := make([]runtime.Object, len(nodes))
	for i, n := range nodes {
		objs[i] = n
	}
	e := &env{t: t, cs: fake.NewClientset(objs...), vms: &fakeVMs{},
		now: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	e.cs.PrependReactor("delete", "nodes", func(a k8stesting.Action) (bool, runtime.Object, error) {
		e.deletes = append(e.deletes, a.(k8stesting.DeleteActionImpl).GetDeleteOptions())
		return false, nil, nil
	})
	c, err := New(testConfig(), e.cs.CoreV1().Nodes(), e.vms, slog.New(slog.DiscardHandler), nil)
	if err != nil {
		t.Fatal(err)
	}
	c.now = func() time.Time { return e.now }
	e.c = c
	return e
}

func testConfig() Config {
	return Config{Prefix: prefix, NotReady: 10 * time.Minute,
		MaxListingAge: 2 * time.Minute, CallTimeout: time.Second}
}

// once runs one pass and fails the test on an error.
func (e *env) once() {
	e.t.Helper()
	if err := e.c.Once(context.Background()); err != nil {
		e.t.Fatal(err)
	}
}

// pass advances the clock, records a fresh listing and runs one pass.
func (e *env) pass(present ...int) {
	e.t.Helper()
	e.now = e.now.Add(time.Minute)
	e.vms.list(e.now, present...)
	e.once()
}

func (e *env) exists(name string) bool {
	_, err := e.cs.CoreV1().Nodes().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		e.t.Fatal(err)
	}
	return err == nil
}

// mkNode builds a Node whose Ready condition has had status st since since.
func mkNode(name, providerID string, st corev1.ConditionStatus, since time.Time) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name),
			ResourceVersion: "7"},
		Spec: corev1.NodeSpec{ProviderID: providerID},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type: corev1.NodeReady, Status: st, LastTransitionTime: metav1.NewTime(since),
		}}},
	}
}

var longAgo = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

func TestNonPoolNameIgnored(t *testing.T) {
	e := newEnv(t, mkNode("worker-001", "one://5", corev1.ConditionUnknown, longAgo))
	for range 4 {
		e.pass()
	}
	if !e.exists("worker-001") || len(e.deletes) != 0 || len(e.vms.misses) != 0 {
		t.Fatal("a Node without the pool prefix was considered")
	}
}

func TestPoolNameWithoutOneProviderIDIgnored(t *testing.T) {
	e := newEnv(t,
		mkNode(prefix+"aaa111", "", corev1.ConditionFalse, longAgo),
		mkNode(prefix+"bbb222", "aws:///eu/i-1", corev1.ConditionFalse, longAgo),
		mkNode(prefix+"ccc333", "one://x1", corev1.ConditionFalse, longAgo))
	for range 4 {
		e.pass()
	}
	if len(e.deletes) != 0 {
		t.Fatalf("deleted %d Nodes without a one:// provider id", len(e.deletes))
	}
}

func TestOneMissIsNotEnough(t *testing.T) {
	name := prefix + "abc123"
	e := newEnv(t, mkNode(name, "one://42", corev1.ConditionUnknown, longAgo))
	e.pass() // starts watching
	e.pass()
	if !e.exists(name) {
		t.Fatal("deleted after one miss")
	}
	if g := testutil.ToFloat64(e.c.m.Candidates); g != 1 {
		t.Fatalf("candidates = %v, want 1", g)
	}
	e.pass(42) // a sighting resets the streak
	e.pass()
	if !e.exists(name) {
		t.Fatal("deleted although the VM was seen between the misses")
	}
}

// Every listing counts, also those that land between two passes.
func TestEveryListingCounts(t *testing.T) {
	name := prefix + "abc123"
	e := newEnv(t, mkNode(name, "one://42", corev1.ConditionUnknown, longAgo))
	e.pass()
	e.now = e.now.Add(time.Minute)
	e.vms.list(e.now.Add(-30 * time.Second))
	e.vms.list(e.now)
	e.once()
	if e.exists(name) {
		t.Fatal("two listings without the VM between passes must delete")
	}
}

func TestStaleListingResets(t *testing.T) {
	name := prefix + "abc123"
	e := newEnv(t, mkNode(name, "one://42", corev1.ConditionUnknown, longAgo))
	e.pass()
	e.pass()
	e.now = e.now.Add(5 * time.Minute) // no listing since: stale
	e.vms.misses[42] = 2               // even a full count is not acted on
	e.once()
	if !e.exists(name) || e.vms.misses[42] != 0 {
		t.Fatalf("stale listing: exists=%v misses=%v", e.exists(name), e.vms.misses)
	}
	e.pass()
	if !e.exists(name) {
		t.Fatal("the streak survived a stale listing")
	}
	e.pass()
	if e.exists(name) {
		t.Fatal("two fresh misses after the stale one must delete")
	}
}

func TestNoListingYetDoesNothing(t *testing.T) {
	name := prefix + "abc123"
	e := newEnv(t, mkNode(name, "one://42", corev1.ConditionUnknown, longAgo))
	e.vms.misses = map[int]int{42: 5}
	e.once()
	if !e.exists(name) {
		t.Fatal("deleted without any successful listing")
	}
}

func TestReadyOrRecentlyNotReadyNodeKept(t *testing.T) {
	ready := prefix + "ready1"
	recent := prefix + "recnt1"
	noCond := prefix + "nocnd1"
	e := newEnv(t,
		mkNode(ready, "one://1", corev1.ConditionTrue, longAgo),
		mkNode(recent, "one://2", corev1.ConditionFalse, time.Time{}),
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: noCond},
			Spec: corev1.NodeSpec{ProviderID: "one://3"}})
	n, _ := e.cs.CoreV1().Nodes().Get(context.Background(), recent, metav1.GetOptions{})
	n.Status.Conditions[0].LastTransitionTime = metav1.NewTime(e.now.Add(-2 * time.Minute))
	if _, err := e.cs.CoreV1().Nodes().Update(context.Background(), n, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	for range 4 { // NotReady for 6 minutes by the last pass
		e.pass()
	}
	if len(e.deletes) != 0 {
		t.Fatalf("deleted %d Nodes that were Ready, recently NotReady or without a condition",
			len(e.deletes))
	}
	for range 4 {
		e.pass()
	}
	if e.exists(recent) || !e.exists(ready) || !e.exists(noCond) {
		t.Fatal("only the Node NotReady for 10m must go once it is old enough")
	}
}

func TestDeletesWithPreconditions(t *testing.T) {
	name := prefix + "abc123"
	keep := prefix + "def456"
	e := newEnv(t,
		mkNode(name, "one://42", corev1.ConditionUnknown, longAgo),
		mkNode(keep, "one://43", corev1.ConditionUnknown, longAgo))
	e.pass(43)
	e.pass(43)
	e.pass(43)
	if e.exists(name) || !e.exists(keep) {
		t.Fatal("want only the Node of the missing VM deleted")
	}
	if len(e.deletes) != 1 {
		t.Fatalf("deletes = %d, want 1", len(e.deletes))
	}
	p := e.deletes[0].Preconditions
	if p == nil || p.UID == nil || *p.UID != types.UID("uid-"+name) ||
		p.ResourceVersion == nil || *p.ResourceVersion != "7" {
		t.Fatalf("preconditions = %+v", p)
	}
	if v := testutil.ToFloat64(e.c.m.Deleted); v != 1 {
		t.Fatalf("deleted counter = %v", v)
	}
	e.pass(43)
	if g := testutil.ToFloat64(e.c.m.Candidates); g != 0 {
		t.Fatalf("candidates after the delete = %v, want 0", g)
	}
}

// The count is read again right before each delete.
func TestRevalidatedBeforeDelete(t *testing.T) {
	for name, change := range map[string]func(e *env){
		"vm seen again":   func(e *env) { e.vms.list(e.now, 42) },
		"count below two": func(e *env) { e.vms.misses[42] = 1 },
		"listing stale":   func(e *env) { e.vms.at = e.now.Add(-10 * time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			node := prefix + "abc123"
			e := newEnv(t, mkNode(node, "one://42", corev1.ConditionUnknown, longAgo))
			e.pass()
			e.pass()
			e.vms.onRevalidate(func() { change(e) })
			e.pass()
			if !e.exists(node) || len(e.deletes) != 0 {
				t.Fatal("deleted although the recheck no longer qualified")
			}
		})
	}
}

func TestConflictAndNotFoundAreTolerated(t *testing.T) {
	name := prefix + "abc123"
	e := newEnv(t, mkNode(name, "one://42", corev1.ConditionUnknown, longAgo))
	gr := schema.GroupResource{Resource: "nodes"}
	errs := []error{apierrors.NewConflict(gr, name, nil), apierrors.NewNotFound(gr, name)}
	e.cs.PrependReactor("delete", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		err := errs[0]
		errs = errs[1:]
		return true, nil, err
	})
	e.pass()
	e.pass()
	e.pass() // conflict
	e.pass() // not found
	if v := testutil.ToFloat64(e.c.m.Deleted); v != 0 {
		t.Fatalf("deleted counter = %v, want 0", v)
	}
	if v := testutil.ToFloat64(e.c.m.Errors); v != 0 {
		t.Fatalf("errors counter = %v, want 0", v)
	}
}

func TestListAndDeleteErrors(t *testing.T) {
	name := prefix + "abc123"
	gr := schema.GroupResource{Resource: "nodes"}
	e := newEnv(t, mkNode(name, "one://42", corev1.ConditionUnknown, longAgo))
	e.cs.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(gr, "", errors.New("rbac"))
	})
	if err := e.c.Once(context.Background()); err == nil {
		t.Fatal("list error: want error")
	}
	if v := testutil.ToFloat64(e.c.m.Errors); v != 1 {
		t.Fatalf("errors counter after list error = %v", v)
	}

	e = newEnv(t, mkNode(name, "one://42", corev1.ConditionUnknown, longAgo))
	e.cs.PrependReactor("delete", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(errors.New("storage down"))
	})
	e.pass()
	e.pass()
	e.now = e.now.Add(time.Minute)
	e.vms.list(e.now)
	if err := e.c.Once(context.Background()); err == nil {
		t.Fatal("delete error: want error")
	}
	if v := testutil.ToFloat64(e.c.m.Errors); v != 1 || !e.exists(name) {
		t.Fatalf("errors counter after delete error = %v", v)
	}
}

// With the real provider: the raw listing decides, and listings between
// passes count.
func TestWithProvider(t *testing.T) {
	const uid = 100
	f := one.NewFake(uid)
	gone := f.Add(uid, prefix+"aaa111", one.StateActive, one.LCMRunning)
	renamed := f.Add(uid, prefix+"bbb222", one.StateActive, one.LCMRunning)
	srv, err := provider.New(provider.Config{
		GroupID: "pool-a", PoolLabel: "example.com/pool", Pool: "pool-a",
		Max: 3, Prefix: prefix, CPU: 4, MemoryMB: 4096, DiskImage: 1, SystemDS: 2,
		VNet: 3, WorkerConfig: []byte("version: v1alpha1\nmachine:\n  type: worker\n"),
		NodeCPU: "4", NodeMemory: "4Gi", NodePods: 110,
		PlacementTimeout: 5 * time.Minute, ProvisionErrorWindow: 15 * time.Minute,
		StaleBound: 2 * time.Minute, CallTimeout: time.Second,
		RefreshRPCTimeout: time.Second,
	}, f, uid, slog.New(slog.DiscardHandler), nil)
	if err != nil {
		t.Fatal(err)
	}
	cs := fake.NewClientset(
		mkNode(prefix+"aaa111", fmt.Sprintf("one://%d", gone), corev1.ConditionUnknown, longAgo),
		mkNode(prefix+"bbb222", fmt.Sprintf("one://%d", renamed), corev1.ConditionUnknown, longAgo))
	c, err := New(testConfig(), cs.CoreV1().Nodes(), srv, slog.New(slog.DiscardHandler), nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	sync := func() {
		if err := srv.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	sync()
	if err := c.Once(ctx); err != nil { // starts watching
		t.Fatal(err)
	}
	f.SetName(renamed, "renamed-by-hand")
	if err := f.TerminateHard(ctx, gone); err != nil {
		t.Fatal(err)
	}
	sync()
	sync()
	if err := c.Once(ctx); err != nil {
		t.Fatal(err)
	}
	list, err := cs.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 1 || list.Items[0].Name != prefix+"bbb222" {
		t.Fatalf("want only the renamed VM's Node kept, got %v", list.Items)
	}
}

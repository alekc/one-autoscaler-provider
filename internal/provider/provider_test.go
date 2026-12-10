package provider

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	pb "github.com/alekc/one-autoscaler-provider/proto"
)

const (
	testUID    = 100
	testPrefix = "pool-a-"
	testGroup  = "pool-a"
)

const workerCfg = "version: v1alpha1\nmachine:\n  type: worker\n  kubelet:\n" +
	"    extraArgs:\n      rotate-server-certificates: \"true\"\n"

func testConfig() Config {
	return Config{
		GroupID: testGroup, PoolLabel: "example.com/pool", Pool: "pool-a",
		Min: 0, Max: 5, Prefix: testPrefix,
		CPU: 4, MemoryMB: 16384, DiskImage: 11, DiskSizeMB: 51200,
		SystemDS: 21, VNet: 77, VMGroup: 12, VMRole: "workers",
		WorkerConfig: []byte(workerCfg),
		NodeCPU:      "4", NodeMemory: "16Gi", NodePods: 110,
		ExtraLabels:      map[string]string{"example.com/tier": "burst"},
		PlacementTimeout: 5 * time.Minute, ProvisionErrorWindow: 15 * time.Minute,
		StaleBound: 2 * time.Minute, CallTimeout: 5 * time.Second,
		RefreshRPCTimeout: 3 * time.Second,
	}
}

type env struct {
	t   *testing.T
	s   *Server
	f   *one.Fake
	now time.Time
}

func newEnv(t *testing.T) *env { return newEnvCfg(t, nil) }

// newEnvCfg builds an env; mut may adjust the config and the fake before
// the server starts.
func newEnvCfg(t *testing.T, mut func(*Config, *one.Fake)) *env {
	t.Helper()
	f := one.NewFake(testUID)
	cfg := testConfig()
	if mut != nil {
		mut(&cfg, f)
	}
	s, err := New(cfg, f, testUID, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, s: s, f: f, now: time.Now()}
	s.now = func() time.Time { return e.now }
	return e
}

func (e *env) startWorker() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.s.Run(ctx); close(done) }()
	e.t.Cleanup(func() { cancel(); <-done })
}

func (e *env) waitIdle() {
	e.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !e.s.Idle() {
		if time.Now().After(deadline) {
			e.t.Fatal("worker did not go idle")
		}
		time.Sleep(time.Millisecond)
	}
}

func (e *env) refresh() {
	e.t.Helper()
	if _, err := e.s.Refresh(context.Background(), &pb.RefreshRequest{}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) sync() {
	e.t.Helper()
	if err := e.s.Sync(context.Background()); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) target() int {
	e.t.Helper()
	r, err := e.s.NodeGroupTargetSize(context.Background(), &pb.NodeGroupTargetSizeRequest{Id: testGroup})
	if err != nil {
		e.t.Fatal(err)
	}
	return int(r.TargetSize)
}

func (e *env) increase(n int32) error {
	_, err := e.s.NodeGroupIncreaseSize(context.Background(),
		&pb.NodeGroupIncreaseSizeRequest{Id: testGroup, Delta: n})
	return err
}

func (e *env) deleteNodes(nodes ...*pb.ExternalGrpcNode) error {
	_, err := e.s.NodeGroupDeleteNodes(context.Background(),
		&pb.NodeGroupDeleteNodesRequest{Id: testGroup, Nodes: nodes})
	return err
}

func node(providerID, name string) *pb.ExternalGrpcNode {
	return &pb.ExternalGrpcNode{ProviderID: providerID, Name: name}
}

func (e *env) forNode(n *pb.ExternalGrpcNode) string {
	e.t.Helper()
	r, err := e.s.NodeGroupForNode(context.Background(), &pb.NodeGroupForNodeRequest{Node: n})
	if err != nil {
		e.t.Fatal(err)
	}
	return r.NodeGroup.Id
}

func code(err error) codes.Code { return status.Code(err) }

func TestInstanceStatusTable(t *testing.T) {
	cfg := testConfig()
	now := time.Now()
	old := now.Add(-10 * time.Minute)
	fresh := now.Add(-time.Minute)
	ancient := now.Add(-48 * time.Hour)
	run := pb.InstanceStatus_instanceRunning
	type want struct {
		state pb.InstanceStatus_InstanceState
		class int32
		code  string
	}
	creating := pb.InstanceStatus_instanceCreating
	cases := []struct {
		name     string
		vm       one.VM
		deleting bool
		want     want
	}{
		{"hold fresh", one.VM{State: one.StateHold, Created: fresh}, false, want{creating, 0, ""}},
		{"hold stuck", one.VM{State: one.StateHold, Created: old}, false, want{creating, 99, "one-stuck-on-hold"}},
		{"pending fresh", one.VM{State: one.StatePending, Created: fresh}, false, want{creating, 0, ""}},
		{"pending too long", one.VM{State: one.StatePending, Created: old}, false, want{creating, 1, "one-placement-timeout"}},
		{"prolog", one.VM{State: one.StateActive, LCMState: 1, Created: old}, false, want{creating, 0, ""}},
		{"boot", one.VM{State: one.StateActive, LCMState: 2, Created: old}, false, want{creating, 0, ""}},
		{"running", one.VM{State: one.StateActive, LCMState: 3, Created: old}, false, want{pb.InstanceStatus_instanceRunning, 0, ""}},
		{"boot failure", one.VM{State: one.StateActive, LCMState: 36, Created: fresh}, false, want{creating, 99, "one-vm-failure"}},
		{"prolog failure", one.VM{State: one.StateActive, LCMState: 39, Created: fresh}, false, want{creating, 99, "one-vm-failure"}},
		{"cloning failure", one.VM{State: one.StateCloningFailure, Created: fresh}, false, want{creating, 99, "one-vm-failure"}},
		{"failure just inside window", one.VM{State: one.StateActive, LCMState: 36, Created: now.Add(-14 * time.Minute)}, false, want{creating, 99, "one-vm-failure"}},
		{"failure past window is running", one.VM{State: one.StateActive, LCMState: 36, Created: now.Add(-16 * time.Minute)}, false, want{run, 0, ""}},
		{"old epilog failure is running", one.VM{State: one.StateActive, LCMState: 40, Created: ancient}, false, want{run, 0, ""}},
		{"old cloning failure is running", one.VM{State: one.StateCloningFailure, Created: ancient}, false, want{run, 0, ""}},
		{"unknown fresh", one.VM{State: one.StateActive, LCMState: 16, Created: fresh}, false, want{run, 0, ""}},
		{"long-running member in unknown is running, no error", one.VM{State: one.StateActive, LCMState: one.LCMUnknown, Created: ancient}, false, want{run, 0, ""}},
		{"boot unknown", one.VM{State: one.StateActive, LCMState: one.LCMBootUnknown, Created: ancient}, false, want{run, 0, ""}},
		{"shutdown", one.VM{State: one.StateActive, LCMState: 12, Created: old}, false, want{pb.InstanceStatus_instanceDeleting, 0, ""}},
		{"shutdown poweroff is not deleting", one.VM{State: one.StateActive, LCMState: one.LCMShutdownOff, Created: old}, false, want{run, 0, ""}},
		{"done", one.VM{State: one.StateDone, Created: old}, false, want{pb.InstanceStatus_instanceDeleting, 0, ""}},
		{"terminate sent", one.VM{State: one.StateActive, LCMState: 3, Created: old}, true, want{pb.InstanceStatus_instanceDeleting, 0, ""}},
		{"poweroff stays running", one.VM{State: 8, Created: old}, false, want{pb.InstanceStatus_instanceRunning, 0, ""}},
	}
	for _, c := range cases {
		got := cfg.instanceStatus(c.vm, c.deleting, now)
		if got.InstanceState != c.want.state {
			t.Errorf("%s: state %v, want %v", c.name, got.InstanceState, c.want.state)
		}
		gotCode, gotClass := "", int32(0)
		if got.ErrorInfo != nil {
			gotCode, gotClass = got.ErrorInfo.ErrorCode, got.ErrorInfo.InstanceErrorClass
		}
		if gotCode != c.want.code || gotClass != c.want.class {
			t.Errorf("%s: error %q/%d, want %q/%d", c.name, gotCode, gotClass, c.want.code, c.want.class)
		}
	}
}

func TestTargetBookkeeping(t *testing.T) {
	e := newEnv(t)
	if err := e.increase(3); err != nil {
		t.Fatal(err)
	}
	if got := e.target(); got != 3 {
		t.Fatalf("target after increase = %d, want 3 (accepted, unallocated)", got)
	}
	e.startWorker()
	e.waitIdle()
	if got := e.target(); got != 3 {
		t.Fatalf("target after allocation = %d, want 3", got)
	}
	vms := e.f.All()
	if len(vms) != 3 {
		t.Fatalf("fake has %d VMs, want 3", len(vms))
	}
	for _, v := range vms {
		if !strings.HasPrefix(v.Name, testPrefix) || v.State != one.StatePending {
			t.Errorf("unexpected VM %+v", v)
		}
		ctx := e.f.Contexts[v.ID]
		for _, w := range []string{`NETWORK="YES"`, `SET_HOSTNAME="$NAME"`, "USER_DATA="} {
			if !strings.Contains(ctx, w) {
				t.Errorf("context of %d lacks %s: %s", v.ID, w, ctx)
			}
		}
	}
	e.refresh()
	victim := vms[0].ID
	if err := e.deleteNodes(node(instanceID(victim), "")); err != nil {
		t.Fatal(err)
	}
	if got := e.target(); got != 2 {
		t.Fatalf("target after delete = %d, want 2", got)
	}
	if e.f.Has(victim) {
		t.Fatal("victim still exists")
	}
	e.refresh()
	if got := e.target(); got != 2 {
		t.Fatalf("target after refresh = %d, want 2", got)
	}
}

func TestIncreaseValidation(t *testing.T) {
	e := newEnv(t)
	if err := e.increase(6); code(err) != codes.InvalidArgument {
		t.Fatalf("over max: %v", err)
	}
	if err := e.increase(0); code(err) != codes.InvalidArgument {
		t.Fatalf("zero delta: %v", err)
	}
	if err := e.increase(5); err != nil {
		t.Fatal(err)
	}
	if err := e.increase(1); code(err) != codes.InvalidArgument {
		t.Fatalf("beyond max with queued: %v", err)
	}
	_, err := e.s.NodeGroupTargetSize(context.Background(), &pb.NodeGroupTargetSizeRequest{Id: "other"})
	if code(err) != codes.NotFound {
		t.Fatalf("unknown group: %v", err)
	}
}

func TestNodeGroupForNode(t *testing.T) {
	e := newEnv(t)
	member := e.f.Add(testUID, testPrefix+"abc123", one.StateActive, one.LCMRunning)
	foreignOwner := e.f.Add(999, testPrefix+"zzz999", one.StateActive, one.LCMRunning)
	noPrefix := e.f.Add(testUID, "someone-elses-vm", one.StateActive, one.LCMRunning)
	e.refresh()

	// (a) existing tofu nodes carry no provider id.
	for _, name := range []string{
		"worker-001", "worker-002", "worker-003", "worker-004",
		"control-plane-001", "control-plane-002",
	} {
		if g := e.forNode(node("", name)); g != "" {
			t.Errorf("%s: got group %q, want none", name, g)
		}
	}
	// (b) a member.
	if g := e.forNode(node(instanceID(member), testPrefix+"abc123")); g != testGroup {
		t.Errorf("member: got %q", g)
	}
	// (c) one:// VMs that are not in the group.
	for _, id := range []int{foreignOwner, noPrefix, 424242} {
		if g := e.forNode(node(instanceID(id), "x")); g != "" {
			t.Errorf("vm %d: got group %q, want none", id, g)
		}
	}
	// (d) fake node: name and provider id are both the instance id.
	if g := e.forNode(node(instanceID(member), instanceID(member))); g != testGroup {
		t.Errorf("fake member node: got %q", g)
	}
	if g := e.forNode(node("aws:///eu/i-1", "n")); g != "" {
		t.Errorf("other scheme: got %q", g)
	}
	if g := e.forNode(node("one://notanumber", "n")); g != "" {
		t.Errorf("bad id: got %q", g)
	}
}

func TestDeleteNodesIdempotentAndRefusesNonMembers(t *testing.T) {
	e := newEnv(t)
	member := e.f.Add(testUID, testPrefix+"aaa111", one.StateActive, one.LCMRunning)
	other := e.f.Add(testUID, "not-ours", one.StateActive, one.LCMRunning)
	foreign := e.f.Add(999, testPrefix+"bbb222", one.StateActive, one.LCMRunning)
	e.refresh()

	for _, id := range []int{other, foreign} {
		err := e.deleteNodes(node(instanceID(member), ""), node(instanceID(id), ""))
		if code(err) != codes.FailedPrecondition {
			t.Fatalf("vm %d: want FailedPrecondition, got %v", id, err)
		}
		if !e.f.Has(member) || !e.f.Has(id) {
			t.Fatalf("a refused request deleted something (vm %d)", id)
		}
	}
	if err := e.deleteNodes(node("", "worker-001")); code(err) != codes.FailedPrecondition {
		t.Fatalf("tofu node: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := e.deleteNodes(node(instanceID(member), instanceID(member))); err != nil {
			t.Fatalf("delete #%d: %v", i, err)
		}
	}
	if e.f.Has(member) {
		t.Fatal("member not deleted")
	}
	if n := e.f.Count("terminate"); n != 1 {
		t.Fatalf("terminate called %d times, want 1", n)
	}
	if err := e.deleteNodes(node(instanceID(31337), "")); err != nil {
		t.Fatalf("gone VM must succeed: %v", err)
	}
	if !e.f.Has(other) || !e.f.Has(foreign) {
		t.Fatal("non-member deleted")
	}
	// A name is no proof of membership: no provider id, no delete.
	byName := e.f.Add(testUID, testPrefix+"ccc333", one.StateActive, one.LCMRunning)
	e.refresh()
	if err := e.deleteNodes(node("", testPrefix+"ccc333")); code(err) != codes.FailedPrecondition {
		t.Fatalf("name-only node: %v", err)
	}
	if err := e.deleteNodes(node("", instanceID(byName))); code(err) != codes.FailedPrecondition {
		t.Fatalf("id only in the name: %v", err)
	}
	if !e.f.Has(byName) {
		t.Fatal("name-only node deleted a VM")
	}
}

func TestDeleteNodesTerminateErrorIsReported(t *testing.T) {
	e := newEnv(t)
	member := e.f.Add(testUID, testPrefix+"aaa111", one.StateActive, one.LCMRunning)
	e.refresh()
	e.f.FailNext("terminate", errors.New("boom"))
	if err := e.deleteNodes(node(instanceID(member), "")); code(err) != codes.Unavailable {
		t.Fatalf("want Unavailable, got %v", err)
	}
	if err := e.deleteNodes(node(instanceID(member), "")); err != nil {
		t.Fatalf("retry: %v", err)
	}
}

func TestDecreaseTargetSize(t *testing.T) {
	e := newEnv(t)
	running := e.f.Add(testUID, testPrefix+"run111", one.StateActive, one.LCMRunning)
	e.refresh()
	if err := e.increase(2); err != nil {
		t.Fatal(err)
	}
	dec := func(d int32) error {
		_, err := e.s.NodeGroupDecreaseTargetSize(context.Background(),
			&pb.NodeGroupDecreaseTargetSizeRequest{Id: testGroup, Delta: d})
		return err
	}
	if err := dec(1); code(err) != codes.InvalidArgument {
		t.Fatalf("positive delta: %v", err)
	}
	if err := dec(-3); code(err) != codes.FailedPrecondition {
		t.Fatalf("beyond queued: %v", err)
	}
	if got := e.target(); got != 3 {
		t.Fatalf("target = %d, want 3", got)
	}
	if err := dec(-1); err != nil {
		t.Fatal(err)
	}
	if got := e.target(); got != 2 {
		t.Fatalf("target = %d, want 2", got)
	}
	e.startWorker()
	e.waitIdle()
	if n := len(e.f.All()); n != 2 {
		t.Fatalf("%d VMs, want the running one plus one allocation", n)
	}
	if err := dec(-1); code(err) != codes.FailedPrecondition {
		t.Fatalf("nothing left to cancel: %v", err)
	}
	if !e.f.Has(running) || e.f.Count("terminate") != 0 {
		t.Fatal("decrease touched a running VM")
	}
}

func TestRefreshTolerance(t *testing.T) {
	e := newEnv(t)
	e.f.Add(testUID, testPrefix+"aaa111", one.StateActive, one.LCMRunning)
	e.refresh()
	e.f.FailNext("list", errors.New("rpc down"))
	e.now = e.now.Add(time.Minute)
	if _, err := e.s.Refresh(context.Background(), &pb.RefreshRequest{}); err != nil {
		t.Fatalf("blip inside the bound must succeed: %v", err)
	}
	if got := e.target(); got != 1 {
		t.Fatalf("last snapshot lost, target = %d", got)
	}
	e.f.FailNext("list", errors.New("rpc down"))
	e.now = e.now.Add(2 * time.Minute)
	if _, err := e.s.Refresh(context.Background(), &pb.RefreshRequest{}); code(err) != codes.Unavailable {
		t.Fatalf("beyond the bound must fail: %v", err)
	}
	e.refresh()
}

func TestRefreshFailsBeforeFirstListing(t *testing.T) {
	e := newEnv(t)
	e.f.FailNext("list", errors.New("down"))
	if _, err := e.s.Refresh(context.Background(), &pb.RefreshRequest{}); code(err) != codes.Unavailable {
		t.Fatalf("got %v", err)
	}
}

func TestProvisionFailureTerminatesVM(t *testing.T) {
	for _, step := range []string{"update", "release"} {
		t.Run(step, func(t *testing.T) {
			e := newEnv(t)
			e.f.FailNext(step, errors.New("rpc error"))
			e.startWorker()
			if err := e.increase(1); err != nil {
				t.Fatal(err)
			}
			e.waitIdle()
			if n := len(e.f.All()); n != 0 {
				t.Fatalf("%d VMs left, want 0", n)
			}
			if e.f.Count("terminate") != 1 {
				t.Fatalf("terminate calls = %d", e.f.Count("terminate"))
			}
			if got := e.target(); got != 1 {
				t.Fatalf("target = %d, want 1 (a failed-provision placeholder)", got)
			}
			ph := e.placeholders()
			if len(ph) != 1 || ph[0].Status.ErrorInfo.GetInstanceErrorClass() != errClassOther {
				t.Fatalf("placeholders = %v", ph)
			}
		})
	}
}

func TestProvisionKeepsStuckVMWhenTerminateFails(t *testing.T) {
	e := newEnv(t)
	e.f.FailNext("release", errors.New("rpc error"))
	e.f.FailNext("terminate", errors.New("rpc error"))
	e.startWorker()
	if err := e.increase(1); err != nil {
		t.Fatal(err)
	}
	e.waitIdle()
	if got := e.target(); got != 1 {
		t.Fatalf("stuck VM must stay counted, target = %d", got)
	}
	if ph := e.placeholders(); len(ph) != 0 {
		t.Fatalf("the VM is counted, so no placeholder: %v", ph)
	}
}

func TestNodeGroupNodesReportsEveryMember(t *testing.T) {
	e := newEnv(t)
	run := e.f.Add(testUID, testPrefix+"aaa111", one.StateActive, one.LCMRunning)
	bad := e.f.Add(testUID, testPrefix+"bbb222", one.StateActive, 36)
	e.f.Add(testUID, "foreign", one.StateActive, one.LCMRunning)
	e.refresh()
	r, err := e.s.NodeGroupNodes(context.Background(), &pb.NodeGroupNodesRequest{Id: testGroup})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Instances) != 2 {
		t.Fatalf("%d instances, want 2", len(r.Instances))
	}
	got := map[string]*pb.InstanceStatus{}
	for _, in := range r.Instances {
		got[in.Id] = in.Status
	}
	if got[instanceID(run)].InstanceState != pb.InstanceStatus_instanceRunning {
		t.Errorf("running VM: %v", got[instanceID(run)])
	}
	if s := got[instanceID(bad)]; s.InstanceState != pb.InstanceStatus_instanceCreating || s.ErrorInfo == nil {
		t.Errorf("failed VM: %v", s)
	}
}

func TestLongRunningMemberIsNeverFailed(t *testing.T) {
	e := newEnv(t)
	long := e.now.Add(-72 * time.Hour)
	unk := e.f.Add(testUID, testPrefix+"unk111", one.StateActive, one.LCMUnknown)
	bu := e.f.Add(testUID, testPrefix+"bun222", one.StateActive, one.LCMBootUnknown)
	oldFail := e.f.Add(testUID, testPrefix+"old333", one.StateActive, 40)
	newFail := e.f.Add(testUID, testPrefix+"new444", one.StateActive, 36)
	for _, id := range []int{unk, bu, oldFail} {
		e.f.SetCreated(id, long)
	}
	e.refresh()
	r, err := e.s.NodeGroupNodes(context.Background(), &pb.NodeGroupNodesRequest{Id: testGroup})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]*pb.InstanceStatus{}
	for _, in := range r.Instances {
		got[in.Id] = in.Status
	}
	for _, id := range []int{unk, bu, oldFail} {
		s := got[instanceID(id)]
		if s.InstanceState != pb.InstanceStatus_instanceRunning || s.ErrorInfo != nil {
			t.Errorf("vm %d: %v, want running without error info", id, s)
		}
	}
	if s := got[instanceID(newFail)]; s.ErrorInfo == nil {
		t.Errorf("young failed VM must carry error info: %v", s)
	}
	if v := gaugeValue(t, e.s.m.FailedVMs); v != 2 {
		t.Errorf("failed_vms = %v, want 2 (old and new failure states)", v)
	}
}

func TestOrphanMetrics(t *testing.T) {
	e := newEnv(t)
	e.f.Add(testUID, testPrefix+"aaa111", one.StateActive, one.LCMRunning)
	e.f.Add(testUID, "stray-1", one.StateActive, one.LCMRunning)
	e.f.Add(testUID, "stray-2", one.StateActive, one.LCMRunning)
	e.f.Leases = 4
	e.sync()
	if v := gaugeValue(t, e.s.m.ForeignVMs); v != 2 {
		t.Errorf("foreign = %v, want 2", v)
	}
	if v := gaugeValue(t, e.s.m.OrphanLeases); v != 3 {
		t.Errorf("orphan leases = %v, want 3", v)
	}
	if n := len(e.f.All()); n != 3 || e.f.Count("terminate") != 0 {
		t.Error("orphans must never be deleted")
	}
}

func TestTemplateNodeInfo(t *testing.T) {
	e := newEnv(t)
	r, err := e.s.NodeGroupTemplateNodeInfo(context.Background(), &pb.NodeGroupTemplateNodeInfoRequest{Id: testGroup})
	if err != nil {
		t.Fatal(err)
	}
	var n corev1.Node
	if err := n.Unmarshal(r.NodeBytes); err != nil {
		t.Fatal(err)
	}
	if n.Labels["example.com/pool"] != "pool-a" || n.Labels["kubernetes.io/arch"] != "amd64" ||
		n.Labels["kubernetes.io/os"] != "linux" || n.Labels["example.com/tier"] != "burst" {
		t.Errorf("labels: %v", n.Labels)
	}
	if len(n.Spec.Taints) != 1 || n.Spec.Taints[0].Effect != corev1.TaintEffectNoSchedule ||
		n.Spec.Taints[0].Key != "example.com/pool" || n.Spec.Taints[0].Value != "pool-a" {
		t.Errorf("taints: %v", n.Spec.Taints)
	}
	cpu := n.Status.Allocatable[corev1.ResourceCPU]
	mem := n.Status.Allocatable[corev1.ResourceMemory]
	pods := n.Status.Allocatable[corev1.ResourcePods]
	if cpu.String() != "4" || mem.String() != "16Gi" || pods.Value() != 110 {
		t.Errorf("allocatable: %v %v %v", cpu.String(), mem.String(), pods.String())
	}
	if n.Status.Conditions[0].Type != corev1.NodeReady || n.Status.Conditions[0].Status != corev1.ConditionTrue {
		t.Errorf("conditions: %v", n.Status.Conditions)
	}
}

func TestStaticRPCs(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	if _, err := e.s.PricingNodePrice(ctx, &pb.PricingNodePriceRequest{}); code(err) != codes.Unimplemented {
		t.Error("PricingNodePrice")
	}
	if _, err := e.s.PricingPodPrice(ctx, &pb.PricingPodPriceRequest{}); code(err) != codes.Unimplemented {
		t.Error("PricingPodPrice")
	}
	if _, err := e.s.NodeGroupGetOptions(ctx, &pb.NodeGroupAutoscalingOptionsRequest{Id: testGroup}); code(err) != codes.Unimplemented {
		t.Error("NodeGroupGetOptions")
	}
	if r, err := e.s.GPULabel(ctx, &pb.GPULabelRequest{}); err != nil || r.Label != "" {
		t.Error("GPULabel")
	}
	if r, err := e.s.GetAvailableGPUTypes(ctx, &pb.GetAvailableGPUTypesRequest{}); err != nil || len(r.GpuTypes) != 0 {
		t.Error("GetAvailableGPUTypes")
	}
	if _, err := e.s.Cleanup(ctx, &pb.CleanupRequest{}); err != nil {
		t.Error("Cleanup")
	}
	g, err := e.s.NodeGroups(ctx, &pb.NodeGroupsRequest{})
	if err != nil || len(g.NodeGroups) != 1 || g.NodeGroups[0].Id != testGroup || g.NodeGroups[0].MaxSize != 5 {
		t.Errorf("NodeGroups: %v %v", g, err)
	}
}

func TestPoolLabelReservedKeys(t *testing.T) {
	for _, key := range []string{
		"kubernetes.io/pool", "k8s.io/pool", "node.kubernetes.io/pool",
		"node-role.kubernetes.io/worker", "kubernetes.io/arch", "kubernetes.io/os",
	} {
		c := testConfig()
		c.PoolLabel = key
		if err := c.Validate(); err == nil {
			t.Errorf("pool label %q: want error", key)
		}
	}
	c := testConfig()
	c.ExtraLabels["example.com/pool"] = "other"
	if err := c.Validate(); err == nil {
		t.Error("node labels that set the pool label: want error")
	}
	c = testConfig()
	c.PoolLabel = "pool"
	if err := c.Validate(); err != nil {
		t.Errorf("unprefixed key: %v", err)
	}
}

func TestTemplateNodeInfoTaintEffect(t *testing.T) {
	for _, effect := range []corev1.TaintEffect{corev1.TaintEffectNoSchedule, corev1.TaintEffectPreferNoSchedule} {
		e := newEnvCfg(t, func(c *Config, _ *one.Fake) { c.PoolTaintEffect = string(effect) })
		r, err := e.s.NodeGroupTemplateNodeInfo(context.Background(),
			&pb.NodeGroupTemplateNodeInfoRequest{Id: testGroup})
		if err != nil {
			t.Fatal(err)
		}
		var n corev1.Node
		if err := n.Unmarshal(r.NodeBytes); err != nil {
			t.Fatal(err)
		}
		if len(n.Spec.Taints) != 1 || n.Spec.Taints[0].Effect != effect ||
			n.Spec.Taints[0].Key != "example.com/pool" || n.Spec.Taints[0].Value != "pool-a" {
			t.Errorf("%s: taints %v", effect, n.Spec.Taints)
		}
	}
}

func TestConfigValidate(t *testing.T) {
	mut := map[string]func(*Config){
		"no vnet":       func(c *Config) { c.VNet = 0 },
		"no image":      func(c *Config) { c.DiskImage = 0 },
		"no prefix":     func(c *Config) { c.Prefix = "" },
		"upper prefix":  func(c *Config) { c.Prefix = "Infra-" },
		"long prefix":   func(c *Config) { c.Prefix = strings.Repeat("a", 60) },
		"min>max":       func(c *Config) { c.Min = 9 },
		"no ds":         func(c *Config) { c.SystemDS = 0 },
		"role only":     func(c *Config) { c.VMGroup = 0 },
		"no worker cfg": func(c *Config) { c.WorkerConfig = nil },
		"bad quantity":  func(c *Config) { c.NodeMemory = "lots" },
		"no pool":       func(c *Config) { c.Pool = "" },
		"no pool label": func(c *Config) { c.PoolLabel = "" },
		"taint effect":  func(c *Config) { c.PoolTaintEffect = "NoExecute" },
		"bad pool key":  func(c *Config) { c.PoolLabel = "a/b/c" },
		"bad pool":      func(c *Config) { c.Pool = "-x-" },
		"no cpu":        func(c *Config) { c.CPU = 0 },
		"worker cfg without v1alpha1": func(c *Config) {
			c.WorkerConfig = []byte("apiVersion: v1alpha1\nkind: HostnameConfig\n")
		},
		"worker cfg bad yaml": func(c *Config) {
			c.WorkerConfig = []byte("version: v1alpha1\nmachine: [\n")
		},
		"window not above placement": func(c *Config) {
			c.ProvisionErrorWindow = c.PlacementTimeout
		},
		"no window":          func(c *Config) { c.ProvisionErrorWindow = 0 },
		"refresh rpc 5s":     func(c *Config) { c.RefreshRPCTimeout = 5 * time.Second },
		"no refresh timeout": func(c *Config) { c.RefreshRPCTimeout = 0 },
	}
	for name, f := range mut {
		c := testConfig()
		f(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
	c := testConfig()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

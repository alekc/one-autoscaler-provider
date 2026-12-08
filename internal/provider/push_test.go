package provider

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"gopkg.in/yaml.v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/alekc/one-autoscaler-provider/internal/bootstrap"
	"github.com/alekc/one-autoscaler-provider/internal/one"
	"github.com/alekc/one-autoscaler-provider/internal/talosapi"
)

var (
	loopback = netip.MustParseAddr("127.0.0.1")
	listAll  = metav1.ListOptions{}
)

// nodeSet is a NodeLister the test controls. script, when not empty, is
// consumed one answer per call before ids is used.
type nodeSet struct {
	mu     sync.Mutex
	ids    map[int]bool
	err    error
	script []map[int]bool
	calls  int
}

func (n *nodeSet) ProviderIDs(context.Context) (map[int]bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.calls++
	if n.err != nil {
		return nil, n.err
	}
	if len(n.script) > 0 {
		out := n.script[0]
		n.script = n.script[1:]
		return out, nil
	}
	return n.ids, nil
}

func (n *nodeSet) join(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.ids[id] = true
}

// gateMaint wraps the real client: the first refuse probes answer not ready,
// and it counts probes and applies.
type gateMaint struct {
	mu      sync.Mutex
	real    *talosapi.Client
	refuse  int
	probes  int
	applies int
	probed  chan struct{}
}

func (g *gateMaint) Probe(ctx context.Context, ip netip.Addr) (talosapi.Class, error) {
	g.mu.Lock()
	g.probes++
	refuse := g.refuse > 0
	if refuse {
		g.refuse--
	}
	ch := g.probed
	g.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	if refuse {
		return talosapi.NotReady, nil
	}
	return g.real.Probe(ctx, ip)
}

func (g *gateMaint) Apply(ctx context.Context, ip netip.Addr, cfg []byte) error {
	g.mu.Lock()
	g.applies++
	g.mu.Unlock()
	return g.real.Apply(ctx, ip, cfg)
}

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// pushEnv is an env in talos-api mode with a fake apid on loopback.
type pushEnv struct {
	*env
	talos *talosapi.Fake
	gate  *gateMaint
	nodes *nodeSet
	cs    *fake.Clientset
	logs  *lockedBuf
}

func newPushEnv(t *testing.T, configured bool) *pushEnv {
	t.Helper()
	tf, err := talosapi.NewFake(configured)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tf.Close)
	pe := &pushEnv{
		talos: tf, nodes: &nodeSet{ids: map[int]bool{}}, cs: fake.NewSimpleClientset(),
		logs: &lockedBuf{},
		gate: &gateMaint{real: &talosapi.Client{Port: tf.Port(), ProbeWait: 100 * time.Millisecond}},
	}
	minter := bootstrap.New(pe.cs.CoreV1().Secrets(bootstrap.Namespace), 20*time.Minute,
		[]string{"system:bootstrappers:nodes"}, nil, nil)
	pe.env = newEnvCfg(t, func(c *Config, f *one.Fake) {
		c.Delivery, c.PushTimeout = DeliveryTalosAPI, 5*time.Minute
		c.Maintenance, c.Nodes, c.Tokens = pe.gate, pe.nodes, minter
		f.AutoRun, f.DefaultIP = true, loopback
	})
	pe.s.log = slog.New(slog.NewTextHandler(pe.logs, nil))
	return pe
}

// create asks for one VM and waits until it is allocated and released.
func (pe *pushEnv) create() int {
	pe.t.Helper()
	pe.startWorker()
	if err := pe.increase(1); err != nil {
		pe.t.Fatal(err)
	}
	pe.waitIdle()
	pe.sync()
	vms := pe.f.All()
	if len(vms) == 0 {
		pe.t.Fatal("no VM was created")
	}
	return vms[len(vms)-1].ID
}

func (pe *pushEnv) tick() { pe.s.pushOnce(context.Background()) }

func (pe *pushEnv) mints() int {
	pe.t.Helper()
	l, err := pe.cs.CoreV1().Secrets(bootstrap.Namespace).List(context.Background(), listAll)
	if err != nil {
		pe.t.Fatal(err)
	}
	return len(l.Items)
}

func (pe *pushEnv) pushes(result string) int {
	return int(testutil.ToFloat64(pe.s.m.ConfigPushes.WithLabelValues(result)))
}

func TestTalosAPIAllocateHasNoUserDataAndNoUpdate(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.create()
	if len(pe.f.Templates) != 1 {
		t.Fatalf("%d templates", len(pe.f.Templates))
	}
	tpl := pe.f.Templates[0]
	if strings.Contains(tpl, "USER_DATA") {
		t.Fatalf("template carries USER_DATA:\n%s", tpl)
	}
	for _, want := range []string{`NETWORK="YES"`, `SET_HOSTNAME="$NAME"`} {
		if !strings.Contains(tpl, want) {
			t.Errorf("template lacks %s:\n%s", want, tpl)
		}
	}
	if n := pe.f.Count("update"); n != 0 {
		t.Errorf("%d updateconf calls, want 0", n)
	}
	if n := pe.f.Count("release"); n != 1 {
		t.Errorf("%d releases, want 1", n)
	}
	if n := pe.mints(); n != 0 {
		t.Errorf("%d tokens minted at allocation, want 0", n)
	}
}

func TestTalosAPIKeepOnHoldDoesNotRelease(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.s.cfg.KeepOnHold = true
	pe.create()
	if n := pe.f.Count("release"); n != 0 {
		t.Fatalf("%d releases with release=false, want 0", n)
	}
}

func TestUserDataModeStillWritesUserData(t *testing.T) {
	e := newEnv(t)
	e.startWorker()
	if err := e.increase(1); err != nil {
		t.Fatal(err)
	}
	e.waitIdle()
	if !strings.Contains(e.f.Templates[0], "USER_DATA") || e.f.Count("update") != 1 {
		t.Fatalf("user-data mode changed:\n%s", e.f.Templates[0])
	}
}

func TestPushSendsPatchedYAMLWithProviderIDAndToken(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	if n := pe.mints(); n != 0 {
		t.Fatalf("%d tokens before the push", n)
	}
	pe.tick()
	got := pe.talos.Applies()
	if len(got) != 1 {
		t.Fatalf("%d applies, want 1", len(got))
	}
	var cfg struct {
		Machine struct {
			Kubelet struct {
				ExtraArgs map[string]string `yaml:"extraArgs"`
			} `yaml:"kubelet"`
		} `yaml:"machine"`
		Cluster struct {
			Token string `yaml:"token"`
		} `yaml:"cluster"`
	}
	if err := yaml.Unmarshal(got[0], &cfg); err != nil {
		t.Fatalf("pushed data is not YAML: %v\n%s", err, got[0])
	}
	if pid := cfg.Machine.Kubelet.ExtraArgs["provider-id"]; pid != instanceID(id) {
		t.Fatalf("provider-id = %q, want %q", pid, instanceID(id))
	}
	l, _ := pe.cs.CoreV1().Secrets(bootstrap.Namespace).List(context.Background(), listAll)
	if len(l.Items) != 1 {
		t.Fatalf("%d tokens minted, want 1", len(l.Items))
	}
	d := l.Items[0].Data
	if want := string(d["token-id"]) + "." + string(d["token-secret"]); cfg.Cluster.Token != want {
		t.Fatalf("cluster.token = %q, want the minted token", cfg.Cluster.Token)
	}
	if m := pe.talos.Modes(); len(m) != 1 || m[0].String() != "AUTO" {
		t.Fatalf("modes = %v", m)
	}
	logs := pe.logs.String()
	if !strings.Contains(logs, "worker config pushed") {
		t.Fatalf("no push log line:\n%s", logs)
	}
	for _, secret := range []string{cfg.Cluster.Token, string(d["token-secret"]), "rotate-server-certificates"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("logs leak %q:\n%s", secret, logs)
		}
	}
	if pe.pushes("ok") != 1 {
		t.Fatalf("ok pushes = %d", pe.pushes("ok"))
	}
	// Done: later ticks touch nothing.
	probes := pe.gate.probes
	pe.tick()
	if pe.gate.probes != probes || len(pe.talos.Applies()) != 1 {
		t.Fatal("a pushed VM was probed or pushed again")
	}
}

func TestPushOnlyToRunningVMsWithoutANode(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.f.AutoRun = false
	id := pe.create() // PENDING: released but not running
	pe.tick()
	if pe.gate.probes != 0 {
		t.Fatal("probed a VM that is not running")
	}
	pe.f.Set(id, one.StateActive, one.LCMBoot)
	pe.sync()
	pe.tick()
	if pe.gate.probes != 0 {
		t.Fatal("probed a VM that is still booting")
	}
	pe.f.Set(id, one.StateActive, one.LCMRunning)
	pe.sync()
	pe.nodes.join(id)
	pe.tick()
	if pe.gate.probes != 0 || len(pe.talos.Applies()) != 0 {
		t.Fatal("pushed to a VM that already has a Node")
	}
	if g := testutil.ToFloat64(pe.s.m.ConfigPushPending); g != 0 {
		t.Fatalf("pending gauge = %v after the join", g)
	}
}

func TestRefusedProbesMintNothingAndRetry(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.gate.refuse = 3
	pe.create()
	for range 3 {
		pe.tick()
	}
	if pe.mints() != 0 || len(pe.talos.Applies()) != 0 {
		t.Fatalf("mints=%d applies=%d after refusals", pe.mints(), len(pe.talos.Applies()))
	}
	if pe.pushes("not_ready") != 3 {
		t.Fatalf("not_ready = %d, want 3", pe.pushes("not_ready"))
	}
	if g := testutil.ToFloat64(pe.s.m.ConfigPushPending); g != 1 {
		t.Fatalf("pending gauge = %v, want 1", g)
	}
	pe.tick()
	if pe.mints() != 1 || len(pe.talos.Applies()) != 1 {
		t.Fatalf("mints=%d applies=%d after the retry, want 1 and 1",
			pe.mints(), len(pe.talos.Applies()))
	}
}

func TestFailedApplyRetriesWithTheCachedToken(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.create()
	pe.talos.SetFailApply(errors.New("boom"))
	pe.tick()
	pe.tick()
	if pe.pushes("error") != 2 || pe.mints() != 1 {
		t.Fatalf("errors=%d mints=%d, want 2 and 1", pe.pushes("error"), pe.mints())
	}
	pe.talos.SetFailApply(nil)
	pe.tick()
	if len(pe.talos.Applies()) != 1 || pe.mints() != 1 {
		t.Fatalf("applies=%d mints=%d, want 1 and 1", len(pe.talos.Applies()), pe.mints())
	}
}

func TestExpiringCachedTokenIsMintedAgain(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.create()
	pe.talos.SetFailApply(errors.New("boom"))
	pe.tick()
	pe.now = pe.now.Add(16 * time.Minute) // under 5 minutes of 20 left
	pe.f.SetStarted(pe.f.All()[0].ID, pe.now)
	pe.s.cfg.PushTimeout = time.Hour
	pe.talos.SetFailApply(nil)
	pe.tick()
	if pe.mints() != 2 {
		t.Fatalf("mints = %d, want 2", pe.mints())
	}
}

func TestCertificateRequiredMeansConfiguredAndNoPush(t *testing.T) {
	pe := newPushEnv(t, true)
	pe.create()
	pe.tick()
	pe.tick()
	if len(pe.talos.Applies()) != 0 || pe.mints() != 0 {
		t.Fatal("pushed to a configured node")
	}
	if pe.pushes("configured") != 1 || pe.gate.probes != 1 {
		t.Fatalf("configured=%d probes=%d, want 1 and 1 (never probed again)",
			pe.pushes("configured"), pe.gate.probes)
	}
	if !strings.Contains(pe.logs.String(), "class=configured") {
		t.Fatalf("first probe not logged:\n%s", pe.logs.String())
	}
	if g := testutil.ToFloat64(pe.s.m.ConfigPushPending); g != 0 {
		t.Fatalf("pending gauge = %v", g)
	}
}

func TestConfiguredVMThatNeverJoinsIsTerminatedAfterTheJoinMargin(t *testing.T) {
	pe := newPushEnv(t, true)
	id := pe.create()
	pe.tick()
	// Past the push timeout but inside the join margin: it may still join.
	pe.f.SetStarted(id, pe.now.Add(-6*time.Minute))
	pe.tick()
	if !pe.f.Has(id) || pe.f.Count("terminate") != 0 {
		t.Fatal("a configured VM was terminated inside the join margin")
	}
	pe.f.SetStarted(id, pe.now.Add(-9*time.Minute))
	pe.tick()
	pe.tick()
	if pe.f.Has(id) || pe.f.Count("terminate") != 1 {
		t.Fatalf("present=%v terminates=%d, want one terminate", pe.f.Has(id), pe.f.Count("terminate"))
	}
	pe.s.mu.Lock()
	n := len(pe.s.failed)
	pe.s.mu.Unlock()
	if n != 1 || len(pe.talos.Applies()) != 0 {
		t.Fatalf("placeholders=%d applies=%d", n, len(pe.talos.Applies()))
	}
}

func TestConfiguredVMWithANodeIsNeverTerminated(t *testing.T) {
	pe := newPushEnv(t, true)
	id := pe.create()
	pe.tick()
	pe.f.SetStarted(id, pe.now.Add(-time.Hour))
	pe.nodes.join(id)
	pe.tick()
	if !pe.f.Has(id) || pe.f.Count("terminate") != 0 {
		t.Fatal("a joined VM was terminated")
	}
}

func TestPushedVMThatNeverJoinsIsTerminatedAfterTheJoinMargin(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.tick() // pushed
	pe.f.SetStarted(id, pe.now.Add(-9*time.Minute))
	pe.tick()
	if pe.f.Has(id) || pe.f.Count("terminate") != 1 {
		t.Fatalf("present=%v terminates=%d", pe.f.Has(id), pe.f.Count("terminate"))
	}
}

func TestRestartBeforeApplyRecoversTheSameVM(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create() // the first process dies here, before any push
	s2, err := New(pe.s.cfg, pe.f, testUID, slog.New(slog.DiscardHandler), nil)
	if err != nil {
		t.Fatal(err)
	}
	s2.now = pe.s.now
	if err := s2.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	s2.pushOnce(context.Background())
	if got := len(pe.talos.Applies()); got != 1 {
		t.Fatalf("%d applies after the restart, want 1", got)
	}
	if vms := pe.f.All(); len(vms) != 1 || vms[0].ID != id {
		t.Fatalf("VMs after the restart: %+v, want only %d", vms, id)
	}
}

func TestRestartAfterAcceptBeforeAckDoesNotPushTwice(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.talos.SetDropReply(true)
	pe.tick()
	if len(pe.talos.Applies()) != 1 || pe.pushes("error") != 1 {
		t.Fatalf("applies=%d errors=%d, want 1 and 1", len(pe.talos.Applies()), pe.pushes("error"))
	}
	s2, err := New(pe.s.cfg, pe.f, testUID, slog.New(slog.DiscardHandler), nil)
	if err != nil {
		t.Fatal(err)
	}
	s2.now = pe.s.now
	if err := s2.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	s2.pushOnce(context.Background())
	if len(pe.talos.Applies()) != 1 {
		t.Fatal("the restarted provider pushed a second time")
	}
	if got := testutil.ToFloat64(s2.m.ConfigPushes.WithLabelValues("configured")); got != 1 {
		t.Fatalf("configured = %v, want 1", got)
	}
	if vms := pe.f.All(); len(vms) != 1 || vms[0].ID != id {
		t.Fatalf("VMs: %+v", vms)
	}
	// The same process learns it on its next tick too.
	pe.tick()
	if len(pe.talos.Applies()) != 1 || pe.pushes("configured") != 1 {
		t.Fatalf("applies=%d configured=%d", len(pe.talos.Applies()), pe.pushes("configured"))
	}
}

func TestAddressChangeBetweenSnapshotAndPushSkips(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.f.SetIPs(id, netip.MustParseAddr("127.0.0.2"))
	pe.tick()
	if pe.gate.probes != 0 || len(pe.talos.Applies()) != 0 {
		t.Fatal("probed or pushed to an address the VM no longer has")
	}
}

func TestVMLeavingRunningBetweenSnapshotAndPushSkips(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.f.Set(id, one.StateActive, one.LCMShutdown)
	pe.tick()
	if pe.gate.probes != 0 {
		t.Fatal("probed a VM that is shutting down")
	}
}

func TestFailedNodeListDoesNothing(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.f.SetStarted(id, pe.now.Add(-time.Hour))
	pe.nodes.err = errors.New("forbidden")
	pe.tick()
	if pe.gate.probes != 0 || len(pe.talos.Applies()) != 0 || pe.f.Count("terminate") != 0 {
		t.Fatal("acted on a tick whose Node list failed")
	}
}

func TestBusyJobPausesPushes(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.create()
	pe.s.mu.Lock()
	pe.s.busy++
	pe.s.mu.Unlock()
	pe.tick()
	if pe.gate.probes != 0 {
		t.Fatal("pushed while an allocation was busy")
	}
}

func TestPushStateIsPrunedWithTheSnapshot(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.tick()
	pe.s.pushMu.Lock()
	_, had := pe.s.pushes[id]
	pe.s.pushMu.Unlock()
	if !had {
		t.Fatal("no push state recorded")
	}
	if err := pe.f.TerminateHard(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	pe.sync()
	pe.tick()
	pe.s.pushMu.Lock()
	n := len(pe.s.pushes)
	pe.s.pushMu.Unlock()
	if n != 0 {
		t.Fatalf("%d push entries left for a VM that is gone", n)
	}
}

func (pe *pushEnv) timedOutVM() int {
	id := pe.create()
	pe.f.SetStarted(id, pe.now.Add(-6*time.Minute))
	pe.gate.refuse = 1 << 20
	return id
}

func TestTimeoutTerminatesOnceAndLeavesAPlaceholder(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.timedOutVM()
	pe.tick()
	if pe.f.Has(id) || pe.f.Count("terminate") != 1 {
		t.Fatalf("VM present=%v terminates=%d", pe.f.Has(id), pe.f.Count("terminate"))
	}
	pe.s.mu.Lock()
	var code string
	if len(pe.s.failed) == 1 {
		code = pe.s.failed[0].code
	}
	pe.s.mu.Unlock()
	if code != "one-config-push-failed" {
		t.Fatalf("placeholder code %q, want one-config-push-failed", code)
	}
	pe.tick()
	pe.sync()
	pe.tick()
	if pe.f.Count("terminate") != 1 || pe.pushes("timeout") != 1 {
		t.Fatalf("terminates=%d timeouts=%d, want 1 and 1", pe.f.Count("terminate"), pe.pushes("timeout"))
	}
	if g := testutil.ToFloat64(pe.s.m.Placeholders); g != 1 {
		t.Fatalf("placeholder gauge = %v", g)
	}
	logs := pe.logs.String()
	if !strings.Contains(logs, "timed out") || !strings.Contains(logs, "level=INFO") ||
		!strings.Contains(logs, "name=pool-a-") {
		t.Fatalf("timeout log lacks level, id or name:\n%s", logs)
	}
}

func TestLateJoinBeforeTimeoutTerminateIsNotKilled(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.timedOutVM()
	// Empty on the first look, joined on the re-check under mutMu.
	pe.nodes.script = []map[int]bool{{}, {id: true}}
	pe.tick()
	if !pe.f.Has(id) || pe.f.Count("terminate") != 0 {
		t.Fatal("terminated a VM that joined in time")
	}
	pe.s.mu.Lock()
	n := len(pe.s.failed)
	pe.s.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d placeholders for a VM that joined", n)
	}
}

func TestDeleteNodesDuringTimeoutLeavesNoPhantomPlaceholder(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.f.KeepOnTerminate = true
	id := pe.timedOutVM()
	pe.gate.probed = make(chan struct{}, 1)
	pe.s.mutMu.Lock() // a DeleteNodes holds it
	done := make(chan struct{})
	go func() { pe.tick(); close(done) }()
	select {
	case <-pe.gate.probed:
	case <-time.After(5 * time.Second):
		t.Fatal("the pusher never probed")
	}
	time.Sleep(50 * time.Millisecond)
	if err := pe.s.terminate(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	pe.s.mutMu.Unlock()
	<-done
	if pe.f.Count("terminate") != 1 {
		t.Fatalf("%d terminates, want the single DeleteNodes one", pe.f.Count("terminate"))
	}
	pe.s.mu.Lock()
	n := len(pe.s.failed)
	pe.s.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d placeholders after a concurrent delete, want 0", n)
	}
}

func TestFailedTerminateAddsNoPlaceholderAndRetries(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.timedOutVM()
	pe.f.FailNext("terminate", errors.New("api down"))
	pe.tick()
	pe.s.mu.Lock()
	n := len(pe.s.failed)
	_, marked := pe.s.deleting[id]
	pe.s.mu.Unlock()
	if n != 0 || marked || !pe.f.Has(id) {
		t.Fatalf("placeholders=%d marked=%v present=%v after a failed terminate", n, marked, pe.f.Has(id))
	}
	if pe.pushes("timeout") != 0 {
		t.Fatal("counted a timeout whose terminate failed")
	}
	pe.tick()
	if pe.f.Has(id) {
		t.Fatal("the retry did not terminate the VM")
	}
	pe.s.mu.Lock()
	n = len(pe.s.failed)
	pe.s.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d placeholders after the retry, want 1", n)
	}
}

func TestHoldWindowRestartInTalosAPIModeIsUnchanged(t *testing.T) {
	pe := newPushEnv(t, false)
	// The old process allocated and died before the release.
	tpl := pe.s.cfg.allocateTemplate(testPrefix + "abc123")
	id, err := pe.f.Allocate(context.Background(), tpl, true)
	if err != nil {
		t.Fatal(err)
	}
	pe.sync()
	if got := pe.target(); got != 1 {
		t.Fatalf("target = %d, want the HOLD VM counted once", got)
	}
	pe.tick()
	if pe.gate.probes != 0 || !pe.f.Has(id) || pe.f.Count("terminate") != 0 {
		t.Fatal("the pusher touched a VM that is still on hold")
	}
	st := pe.s.cfg.instanceStatus(one.VM{ID: id, State: one.StateHold, Created: pe.now}, false, pe.now)
	if st.ErrorInfo != nil {
		t.Fatalf("a fresh HOLD VM has error info %v", st.ErrorInfo)
	}
}

func TestValidatePushSettings(t *testing.T) {
	base := func() Config {
		c := testConfig()
		c.Delivery, c.PushTimeout = DeliveryTalosAPI, 5*time.Minute
		return c
	}
	cases := []struct {
		name string
		mut  func(*Config)
		want string
	}{
		{"ok", func(*Config) {}, ""},
		{"zero timeout", func(c *Config) { c.PushTimeout = 0 }, "push timeout"},
		{"over the window", func(c *Config) { c.PushTimeout = 8 * time.Minute }, "provision error window"},
		{"unknown mode", func(c *Config) { c.Delivery = "carrier-pigeon" }, "delivery"},
	}
	for _, tc := range cases {
		c := base()
		tc.mut(&c)
		err := c.Validate()
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: %v", tc.name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: err %v, want %q", tc.name, err, tc.want)
		}
	}
	c := testConfig()
	c.PushTimeout = 0 // user-data mode ignores the push settings
	if err := c.Validate(); err != nil {
		t.Errorf("user-data mode: %v", err)
	}
	c = base()
	if _, err := New(c, one.NewFake(testUID), testUID, nil, nil); err == nil {
		t.Error("New accepted talos-api without a maintenance client")
	}
}

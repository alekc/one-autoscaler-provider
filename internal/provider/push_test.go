package provider

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"gopkg.in/yaml.v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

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
	// afterProbe, when set, runs after each probe and before its answer is
	// used: the window in which the VM can change under the pusher.
	afterProbe func()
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
	class, err := talosapi.NotReady, error(nil)
	if !refuse {
		class, err = g.real.Probe(ctx, ip)
	}
	g.mu.Lock()
	hook := g.afterProbe
	g.mu.Unlock()
	if hook != nil {
		hook()
	}
	return class, err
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
	talos  *talosapi.Fake
	gate   *gateMaint
	nodes  *nodeSet
	cs     *fake.Clientset
	minter *bootstrap.Minter
	logs   *lockedBuf
	// hook runs at the start of every OpenNebula call; set it with setHook.
	hook atomic.Pointer[func(op string) error]
}

func (pe *pushEnv) setHook(h func(op string) error) { pe.hook.Store(&h) }

func newPushEnv(t *testing.T, configured bool) *pushEnv {
	t.Helper()
	return newPushEnvTTL(t, configured, 20*time.Minute)
}

func newPushEnvTTL(t *testing.T, configured bool, ttl time.Duration) *pushEnv {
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
	minter := bootstrap.New(pe.cs.CoreV1().Secrets(bootstrap.Namespace), ttl,
		[]string{"system:bootstrappers:nodes"}, nil, func() time.Time { return pe.now })
	pe.minter = minter
	pe.env = newEnvCfg(t, func(c *Config, f *one.Fake) {
		c.Delivery, c.PushTimeout = DeliveryTalosAPI, 5*time.Minute
		c.Maintenance, c.Nodes, c.Tokens = pe.gate, pe.nodes, minter
		f.AutoRun, f.DefaultIP = true, loopback
		f.Hook = func(_ context.Context, op string) error {
			if h := pe.hook.Load(); h != nil {
				return (*h)(op)
			}
			return nil
		}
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
	name := ""
	for _, v := range pe.f.All() {
		if v.ID == id {
			name = v.Name
		}
	}
	if vm, _, ok := pe.minter.Registry().Lookup(string(d["token-id"])); !ok || name == "" || vm != name {
		t.Fatalf("registry has %q %v for the token, want %q", vm, ok, name)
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
	pe.f.SetCreated(pe.f.All()[0].ID, pe.now)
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
	if len(pe.talos.Applies()) != 0 || pe.gate.applies != 0 || pe.mints() != 0 {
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
	if got := len(pe.talos.Applies()); got != 1 || pe.gate.applies != 1 {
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
	if len(pe.talos.Applies()) != 1 || pe.pushes("error") != 1 || !pe.talos.Configured() {
		t.Fatalf("applies=%d errors=%d configured=%v, want 1, 1 and an accepted config",
			len(pe.talos.Applies()), pe.pushes("error"), pe.talos.Configured())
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
	if len(pe.talos.Applies()) != 1 || pe.gate.applies != 1 {
		t.Fatal("the restarted provider tried a second apply")
	}
	if got := testutil.ToFloat64(s2.m.ConfigPushes.WithLabelValues("configured")); got != 1 {
		t.Fatalf("configured = %v, want 1", got)
	}
	if vms := pe.f.All(); len(vms) != 1 || vms[0].ID != id {
		t.Fatalf("VMs: %+v", vms)
	}
	// The same process learns it on its next tick too.
	pe.tick()
	if len(pe.talos.Applies()) != 1 || pe.gate.applies != 1 || pe.pushes("configured") != 1 {
		t.Fatalf("applies=%d attempts=%d configured=%d",
			len(pe.talos.Applies()), pe.gate.applies, pe.pushes("configured"))
	}
}

func TestAddressChangeBetweenProbeAndApplyIsNotPushed(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.gate.afterProbe = func() { pe.f.SetIPs(id, netip.MustParseAddr("127.0.0.2")) }
	pe.tick()
	if pe.gate.applies != 0 || len(pe.talos.Applies()) != 0 {
		t.Fatal("pushed to an address the VM no longer has")
	}
}

func TestDeleteBetweenProbeAndApplyIsNotPushed(t *testing.T) {
	for name, keep := range map[string]bool{"vm still listed": true, "vm gone": false} {
		t.Run(name, func(t *testing.T) {
			pe := newPushEnv(t, false)
			pe.f.KeepOnTerminate = keep
			id := pe.create()
			pe.gate.afterProbe = func() {
				if err := pe.s.terminate(context.Background(), id); err != nil {
					t.Error(err)
				}
			}
			pe.tick()
			if pe.gate.applies != 0 || len(pe.talos.Applies()) != 0 {
				t.Fatal("pushed to a VM that was deleted after the probe")
			}
		})
	}
}

func TestJoinBetweenProbeAndApplyIsNotPushed(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.gate.afterProbe = func() { pe.nodes.join(id) }
	pe.tick()
	if pe.gate.applies != 0 {
		t.Fatal("pushed to a VM that joined after the probe")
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
	if g := testutil.ToFloat64(pe.s.m.ConfigPushPending); g != 0 {
		t.Fatalf("pending gauge = %v after the timeout tick, want 0", g)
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

// secondStart builds a provider that has just restarted: same config, same
// OpenNebula, none of the push state, sharing the test's log buffer.
func (pe *pushEnv) secondStart() *Server {
	pe.t.Helper()
	s2, err := New(pe.s.cfg, pe.f, testUID, slog.New(slog.NewTextHandler(pe.logs, nil)), nil)
	if err != nil {
		pe.t.Fatal(err)
	}
	s2.now = pe.s.now
	if err := s2.Sync(context.Background()); err != nil {
		pe.t.Fatal(err)
	}
	return s2
}

func TestOldUnjoinedVMAfterARestartIsNotTerminated(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.f.SetCreated(id, pe.now.Add(-3*time.Hour))
	// A migration restarted the VM two minutes ago: its start is recent but
	// it is still an old VM.
	pe.f.SetStarted(id, pe.now.Add(-2*time.Minute))
	pe.gate.refuse = 1 << 20
	s2 := pe.secondStart()
	for range 3 {
		s2.pushOnce(context.Background())
	}
	if pe.gate.probes != 0 {
		t.Fatalf("%d probes of a VM too old to act on", pe.gate.probes)
	}
	if g := testutil.ToFloat64(s2.m.ConfigPushPending); g != 0 {
		t.Fatalf("pending gauge = %v, want the old VM left out", g)
	}
	if !pe.f.Has(id) || pe.f.Count("terminate") != 0 {
		t.Fatal("a long-running VM without a Node was terminated")
	}
	s2.mu.Lock()
	n := len(s2.failed)
	s2.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d placeholders for a long-running VM", n)
	}
	if got := strings.Count(pe.logs.String(), "older than the provision error window"); got != 1 {
		t.Fatalf("%d warnings, want exactly 1:\n%s", got, pe.logs.String())
	}
}

func TestOldSettledVMAfterARestartIsNotTerminated(t *testing.T) {
	pe := newPushEnv(t, true)
	id := pe.create()
	pe.f.SetCreated(id, pe.now.Add(-3*time.Hour))
	pe.f.SetStarted(id, pe.now.Add(-2*time.Minute))
	s2 := pe.secondStart()
	s2.pushOnce(context.Background())
	s2.pushOnce(context.Background())
	if !pe.f.Has(id) || pe.f.Count("terminate") != 0 {
		t.Fatal("a long-running configured VM without a Node was terminated")
	}
}

func TestRunningVMWithoutAnAddressTimesOut(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.f.SetIPs(id)
	pe.sync()
	pe.tick()
	pe.tick()
	if !pe.f.Has(id) || pe.f.Count("terminate") != 0 {
		t.Fatal("terminated before the push timeout")
	}
	if g := testutil.ToFloat64(pe.s.m.ConfigPushPending); g != 1 {
		t.Fatalf("pending gauge = %v, want the address-less VM counted", g)
	}
	if got := strings.Count(pe.logs.String(), "no IPv4 address"); got != 1 {
		t.Fatalf("%d no-address warnings, want 1", got)
	}
	pe.f.SetStarted(id, pe.now.Add(-6*time.Minute))
	pe.tick()
	if pe.f.Has(id) || pe.f.Count("terminate") != 1 || pe.gate.probes != 0 {
		t.Fatalf("present=%v terminates=%d probes=%d", pe.f.Has(id),
			pe.f.Count("terminate"), pe.gate.probes)
	}
}

func TestZeroStartTimeFallsBackToCreated(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.gate.refuse = 1 << 20
	pe.f.SetStarted(id, time.Time{})
	pe.f.SetCreated(id, pe.now)
	pe.tick()
	if !pe.f.Has(id) {
		t.Fatal("terminated a fresh VM")
	}
	pe.f.SetCreated(id, pe.now.Add(-6*time.Minute))
	pe.tick()
	if pe.f.Has(id) || pe.f.Count("terminate") != 1 {
		t.Fatalf("present=%v terminates=%d, want the VM timed out on its creation time",
			pe.f.Has(id), pe.f.Count("terminate"))
	}
	if !strings.Contains(pe.logs.String(), "no start time") {
		t.Fatalf("no warning for the missing start time:\n%s", pe.logs.String())
	}
}

func TestOneNodeListPerTickAndOldestFirst(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.gate.refuse = 1 << 20
	a, b, c := pe.create(), pe.create(), pe.create()
	pe.f.SetStarted(a, pe.now.Add(-time.Minute))
	pe.f.SetStarted(b, pe.now.Add(-3*time.Minute))
	pe.f.SetStarted(c, pe.now.Add(-2*time.Minute))
	pe.sync()
	cands, _ := pe.s.pushCandidates()
	if len(cands) != 3 || cands[0].ID != b || cands[1].ID != c || cands[2].ID != a {
		t.Fatalf("order %v, want %d %d %d", cands, b, c, a)
	}
	pe.nodes.mu.Lock()
	before := pe.nodes.calls
	pe.nodes.mu.Unlock()
	pe.tick()
	pe.nodes.mu.Lock()
	got := pe.nodes.calls - before
	pe.nodes.mu.Unlock()
	if got != 1 || pe.gate.probes != 3 {
		t.Fatalf("%d Node lists and %d probes, want 1 and 3", got, pe.gate.probes)
	}
}

func TestNoSecondPlaceholderAfterTheDeleteMarkExpires(t *testing.T) {
	// Production defaults: push 5m, window 15m, delete mark 10m.
	pe := newPushEnv(t, false)
	pe.f.KeepOnTerminate = true // an acked terminate, the VM stays listed
	id := pe.timedOutVM()
	pe.tick()
	pe.now = pe.now.Add(deletingBound + time.Minute)
	// Created 20 minutes ago: past the 15 minute window, so only a retry acts.
	pe.f.SetCreated(id, pe.now.Add(-20*time.Minute))
	pe.sync()
	pe.s.mu.Lock()
	target := pe.s.targetLocked()
	pe.s.mu.Unlock()
	if target != 1 {
		t.Fatalf("target = %d with the listed VM, want only the placeholder", target)
	}
	pe.tick()
	pe.s.mu.Lock()
	n := len(pe.s.failed)
	target = pe.s.targetLocked()
	pe.s.mu.Unlock()
	if n != 1 || target != 1 || pe.pushes("timeout") != 1 {
		t.Fatalf("placeholders=%d target=%d timeouts=%d, want 1, 1 and 1",
			n, target, pe.pushes("timeout"))
	}
	if pe.f.Count("terminate") != 2 || !pe.f.Has(id) {
		t.Fatalf("terminates=%d, want the VM retried once", pe.f.Count("terminate"))
	}
	if g := testutil.ToFloat64(pe.s.m.ConfigPushPending); g != 0 {
		t.Fatalf("pending gauge = %v, want 0", g)
	}
}

// ackedButKept builds a VM whose timeout terminate was acknowledged but not
// carried out, then lets the delete mark run out.
func (pe *pushEnv) ackedButKept() int {
	pe.f.KeepOnTerminate = true
	id := pe.timedOutVM()
	pe.tick()
	pe.now = pe.now.Add(deletingBound + time.Minute)
	pe.sync()
	return id
}

func (pe *pushEnv) target1() (target, placeholders int) {
	pe.s.mu.Lock()
	defer pe.s.mu.Unlock()
	return pe.s.targetLocked(), len(pe.s.failed)
}

func TestListedVMCountsAgainOncePlaceholderIsDeletedByTheAutoscaler(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.ackedButKept()
	pe.nodes.join(id) // joins after the terminate: never retried
	pe.tick()
	if n, p := pe.target1(); n != 1 || p != 1 {
		t.Fatalf("target=%d placeholders=%d while the placeholder stands, want 1 and 1", n, p)
	}
	pe.s.mu.Lock()
	var pid string
	for _, f := range pe.s.failed {
		pid = f.id
	}
	pe.s.dropPlaceholdersLocked(map[string]bool{pid: true})
	pe.s.mu.Unlock()
	if n, p := pe.target1(); n != 1 || p != 0 {
		t.Fatalf("target=%d placeholders=%d after the delete, want the VM counted: 1 and 0", n, p)
	}
	pe.tick()
	if n, p := pe.target1(); n != 1 || p != 0 {
		t.Fatalf("target=%d placeholders=%d after another tick, want 1 and 0", n, p)
	}
}

func TestListedVMCountsAgainOncePlaceholderExpires(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.ackedButKept()
	pe.nodes.join(id)
	pe.now = pe.now.Add(placeholderTTL + time.Minute)
	pe.s.mu.Lock()
	pe.s.expirePlaceholdersLocked(pe.now)
	pe.s.mu.Unlock()
	if n, p := pe.target1(); n != 1 || p != 0 {
		t.Fatalf("target=%d placeholders=%d after the TTL, want 1 and 0", n, p)
	}
}

func TestListedVMThatLeavesRunningCountsAgainOncePlaceholderIsGone(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.ackedButKept()
	pe.f.Set(id, one.StateActive, one.LCMUnknown) // not RUNNING: never retried
	pe.sync()
	pe.tick()
	if n, p := pe.target1(); n != 1 || p != 1 {
		t.Fatalf("target=%d placeholders=%d, want 1 and 1", n, p)
	}
	pe.s.mu.Lock()
	pe.s.failed = nil
	pe.s.mu.Unlock()
	if n, _ := pe.target1(); n != 1 {
		t.Fatalf("target=%d with the placeholder gone, want the VM counted", n)
	}
	if pe.pushes("timeout") != 1 {
		t.Fatalf("timeouts = %d, want 1", pe.pushes("timeout"))
	}
}

func TestDeleteMarkDoesNotHideAListedVMOncePlaceholderIsGone(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.f.KeepOnTerminate = true // acked, not carried out
	id := pe.timedOutVM()
	pe.tick()
	if n, p := pe.target1(); n != 1 || p != 1 {
		t.Fatalf("target=%d placeholders=%d, want 1 and 1", n, p)
	}
	pe.s.mu.Lock()
	_, marked := pe.s.deleting[id]
	pe.s.failed = nil // cluster-autoscaler deleted the placeholder
	pe.s.mu.Unlock()
	if !marked {
		t.Fatal("no delete mark: the test does not cover the 10 minute window")
	}
	if n, _ := pe.target1(); n != 1 {
		t.Fatalf("target = %d inside the delete-mark window, want the VM counted", n)
	}
}

func TestConfiguredProbeOfAVMThatMovedDoesNotSettle(t *testing.T) {
	pe := newPushEnv(t, true)
	id := pe.create()
	pe.gate.afterProbe = func() { pe.f.SetIPs(id, netip.MustParseAddr("127.0.0.2")) }
	pe.tick()
	pe.s.pushMu.Lock()
	settled := pe.s.pushes[id] != nil && pe.s.pushes[id].settled
	pe.s.pushMu.Unlock()
	if settled || pe.pushes("configured") != 0 {
		t.Fatalf("settled=%v configured=%d for a VM whose address moved", settled,
			pe.pushes("configured"))
	}
	pe.gate.afterProbe = nil
	pe.f.SetIPs(id, loopback)
	pe.tick()
	if pe.pushes("configured") != 1 {
		t.Fatalf("configured = %d on the next tick, want 1", pe.pushes("configured"))
	}
}

func TestCachedTokenMustOutliveTheChecksAndTheApply(t *testing.T) {
	// The smallest legal TTL for a 30s call timeout: twice the 70s a push needs.
	pe := newPushEnvTTL(t, false, MinPushTokenTTL(30*time.Second))
	pe.s.cfg.CallTimeout = 30 * time.Second
	pe.create()
	pe.talos.SetFailApply(errors.New("boom"))
	pe.tick()
	pe.tick()
	if pe.mints() != 1 {
		t.Fatalf("mints = %d, want the fresh token reused", pe.mints())
	}
	pe.now = pe.now.Add(80 * time.Second) // under 70s left: too short to push
	pe.tick()
	if pe.mints() != 2 {
		t.Fatalf("mints = %d, want a new token once it cannot outlive the apply", pe.mints())
	}
}

func TestShortLivedTokenIsReusedUntilHalfItsTTL(t *testing.T) {
	pe := newPushEnvTTL(t, false, time.Minute)
	pe.create()
	pe.talos.SetFailApply(errors.New("boom"))
	steps := []struct {
		advance time.Duration
		mints   int
	}{
		{0, 1},
		{20 * time.Second, 1}, // 40s left, more than ttl/2
		{20 * time.Second, 2}, // 20s left: minted again
		{5 * time.Second, 2},  // the new token has 55s left
	}
	for i, st := range steps {
		pe.now = pe.now.Add(st.advance)
		pe.tick()
		if got := pe.mints(); got != st.mints {
			t.Fatalf("step %d: %d mints, want %d", i, got, st.mints)
		}
	}
}

func TestAcceptedConfigWithTheNodeStillInMaintenance(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.create()
	pe.talos.SetStayMaintenance(true)
	pe.talos.SetDropReply(true)
	pe.tick()
	if pe.talos.Configured() || len(pe.talos.Applies()) != 1 || pe.pushes("error") != 1 {
		t.Fatalf("configured=%v applies=%d errors=%d", pe.talos.Configured(),
			len(pe.talos.Applies()), pe.pushes("error"))
	}
	// Still in maintenance mode, so the next tick sends the config again; the
	// node takes the same config, which is why that is acceptable.
	pe.tick()
	if pe.gate.applies != 2 || len(pe.talos.Applies()) != 2 {
		t.Fatalf("attempts=%d applies=%d, want 2 and 2", pe.gate.applies, len(pe.talos.Applies()))
	}
	pe.talos.SetConfigured(true)
	pe.tick()
	if pe.gate.applies != 2 || pe.pushes("configured") != 1 {
		t.Fatalf("attempts=%d configured=%d after the switch to mTLS",
			pe.gate.applies, pe.pushes("configured"))
	}
}

func TestOldVMIsNotProbedButStillWatchedForItsNode(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.f.SetCreated(id, pe.now.Add(-3*time.Hour))
	pe.tick()
	if pe.gate.probes != 0 {
		t.Fatal("probed a VM too old to act on")
	}
	pe.nodes.join(id)
	pe.tick()
	pe.s.pushMu.Lock()
	joined := pe.s.pushes[id] != nil && pe.s.pushes[id].joined
	pe.s.pushMu.Unlock()
	if !joined {
		t.Fatal("the old VM's Node was not noticed")
	}
}

func TestWaitingTooLongForTheLockDropsTheTimeoutVerdict(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.s.lockWait = 50 * time.Millisecond
	id := pe.timedOutVM()
	parked := make(chan struct{}, 2)
	pe.s.beforeMut = func() { parked <- struct{}{} }
	pe.s.mutMu.Lock() // a DeleteNodes that runs long
	var unlock sync.Once
	releaseLock := func() { unlock.Do(pe.s.mutMu.Unlock) }
	done := make(chan struct{})
	t.Cleanup(func() { releaseLock(); <-done })
	go func() { pe.tick(); close(done) }()
	waitFor(t, parked, "the timeout at its pre-lock checkpoint")
	time.Sleep(4 * pe.s.lockWait)
	pe.nodes.join(id) // the Node appears while it waits
	releaseLock()
	waitFor(t, done, "the tick")
	pe.s.mu.Lock()
	n := len(pe.s.failed)
	pe.s.mu.Unlock()
	if !pe.f.Has(id) || pe.f.Count("terminate") != 0 || n != 0 {
		t.Fatalf("present=%v terminates=%d placeholders=%d after a long lock wait",
			pe.f.Has(id), pe.f.Count("terminate"), n)
	}
	pe.tick()
	if pe.f.Count("terminate") != 0 {
		t.Fatal("terminated a VM that joined")
	}
}

func TestBusyJobStartingBeforeTheLockStopsTheTimeout(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.timedOutVM()
	pe.s.beforeMut = func() {
		pe.s.mu.Lock()
		pe.s.busy++
		pe.s.mu.Unlock()
	}
	pe.tick()
	if !pe.f.Has(id) || pe.f.Count("terminate") != 0 {
		t.Fatal("terminated while an allocation was busy")
	}
}

func TestTimeoutDeadlineComesFromFreshInfo(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.timedOutVM()
	// The VM restarts while the probe runs, so its start is now recent.
	pe.gate.afterProbe = func() { pe.f.SetStarted(id, pe.now) }
	pe.tick()
	if !pe.f.Has(id) || pe.f.Count("terminate") != 0 {
		t.Fatal("terminated on a deadline computed from a stale start")
	}
}

func TestAddressChangeDuringTheProbeDiscardsTheTimeout(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.timedOutVM()
	pe.gate.afterProbe = func() { pe.f.SetIPs(id, netip.MustParseAddr("127.0.0.2")) }
	pe.tick()
	if !pe.f.Has(id) || pe.f.Count("terminate") != 0 {
		t.Fatal("terminated on a verdict about another address")
	}
	pe.gate.afterProbe = nil
	pe.tick() // classified again against the new address
	if pe.f.Has(id) || pe.f.Count("terminate") != 1 {
		t.Fatalf("present=%v terminates=%d, want the VM timed out on the next tick",
			pe.f.Has(id), pe.f.Count("terminate"))
	}
}

func TestAddressAppearingDuringTheTimeoutCheckDiscardsIt(t *testing.T) {
	pe := newPushEnv(t, false)
	id := pe.create()
	pe.f.SetIPs(id)
	pe.f.SetStarted(id, pe.now.Add(-6*time.Minute))
	pe.sync()
	// The address shows up between the candidate read and the timeout check.
	var calls atomic.Int32
	pe.setHook(func(op string) error {
		if op == "info" && calls.Add(1) == 1 {
			return nil
		}
		if op == "info" && calls.Load() == 2 {
			pe.f.SetIPs(id, loopback)
		}
		return nil
	})
	pe.tick()
	if !pe.f.Has(id) || pe.f.Count("terminate") != 0 {
		t.Fatal("terminated although an address appeared")
	}
}

func TestRemoteApplyMessageAndTokenNeverReachTheLogs(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.create()
	pe.talos.SetEcho(true)
	pe.talos.SetFailApply(errors.New("SENTINEL-remote-detail"))
	pe.tick()
	logs := pe.logs.String()
	if !strings.Contains(logs, "config push failed") {
		t.Fatalf("no failure logged:\n%s", logs)
	}
	l, _ := pe.cs.CoreV1().Secrets(bootstrap.Namespace).List(context.Background(), listAll)
	secret := string(l.Items[0].Data["token-secret"])
	for _, bad := range []string{"SENTINEL", secret, "rotate-server-certificates", "kubelet"} {
		if strings.Contains(logs, bad) {
			t.Fatalf("logs contain %q:\n%s", bad, logs)
		}
	}
	if !strings.Contains(logs, "grpc code") {
		t.Fatalf("the status code is not logged:\n%s", logs)
	}
}

func TestSecretCreateErrorMessageNeverReachesTheLogs(t *testing.T) {
	pe := newPushEnv(t, false)
	pe.cs.PrependReactor("create", "secrets",
		func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("SENTINEL-secret-detail")
		})
	pe.create()
	pe.tick()
	if pe.pushes("error") != 1 || strings.Contains(pe.logs.String(), "SENTINEL") {
		t.Fatalf("errors=%d logs:\n%s", pe.pushes("error"), pe.logs.String())
	}
}

// waitFor receives from ch within a bound or fails the test.
func waitFor(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// deleteVM drives the real NodeGroupDeleteNodes for one VM.
func (pe *pushEnv) deleteVM(id int) error {
	return pe.deleteNodes(node(instanceID(id), "n"))
}

func TestDeleteNodesAndTimeoutTerminateOnce(t *testing.T) {
	for _, deleteFirst := range []bool{true, false} {
		name := "timeout first"
		if deleteFirst {
			name = "delete first"
		}
		t.Run(name, func(t *testing.T) {
			pe := newPushEnv(t, false)
			pe.f.KeepOnTerminate = true
			id := pe.timedOutVM()
			var terminates atomic.Int32
			reached := make(chan struct{})
			release := make(chan struct{})
			var wg sync.WaitGroup
			var once sync.Once
			closeRelease := func() { once.Do(func() { close(release) }) }
			// A failed wait must not leave the workers blocked or mutMu held.
			t.Cleanup(func() { closeRelease(); wg.Wait() })
			pe.setHook(func(op string) error {
				if op != "terminate" {
					return nil
				}
				if terminates.Add(1) == 1 {
					close(reached)
					<-release
				}
				return nil
			})
			first := func() {
				if deleteFirst {
					if err := pe.deleteVM(id); err != nil {
						t.Error(err)
					}
				} else {
					pe.tick()
				}
			}
			second := func() {
				if deleteFirst {
					pe.tick()
				} else if err := pe.deleteVM(id); err != nil {
					t.Error(err)
				}
			}
			parked := make(chan struct{}, 4)
			pe.s.beforeMut = func() { parked <- struct{}{} }
			wg.Add(1)
			go func() { defer wg.Done(); first() }()
			waitFor(t, parked, "the first path at its pre-lock checkpoint")
			waitFor(t, reached, "the first path inside its terminate, holding mutMu")
			wg.Add(1)
			go func() { defer wg.Done(); second() }()
			waitFor(t, parked, "the second path at its pre-lock checkpoint")
			closeRelease()
			wg.Wait()
			if n := terminates.Load(); n != 1 {
				t.Fatalf("%d terminates, want 1", n)
			}
			pe.s.mu.Lock()
			n := len(pe.s.failed)
			pe.s.mu.Unlock()
			want := 0
			if !deleteFirst {
				want = 1 // the timeout won: its placeholder stands
			}
			if n != want {
				t.Fatalf("%d placeholders, want %d", n, want)
			}
		})
	}
}

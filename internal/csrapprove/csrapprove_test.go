package csrapprove

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"log/slog"
	"net"
	"net/netip"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	certv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/alekc/one-autoscaler-provider/internal/one"
)

const (
	prefix   = "pool-a-"
	nodeName = prefix + "abc123"
	username = "system:node:" + nodeName
	otherIP  = "192.0.2.11" // NIC of another pool VM
)

var key = func() *ecdsa.PrivateKey {
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	return k
}()

// fakeListing stands in for provider.Server's cached listing.
type fakeListing struct {
	mu    sync.Mutex
	vms   []one.VM
	fresh bool
	calls int
}

func (f *fakeListing) PoolVMsByName(name string) ([]one.VM, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	var out []one.VM
	for _, v := range f.vms {
		if v.Name == name {
			out = append(out, v)
		}
	}
	return out, f.fresh
}

func addrs(ss ...string) []netip.Addr {
	out := make([]netip.Addr, len(ss))
	for i, s := range ss {
		out[i] = netip.MustParseAddr(s)
	}
	return out
}

func listing() *fakeListing {
	return &fakeListing{fresh: true, vms: []one.VM{
		{ID: 101, Name: nodeName, State: one.StateActive, LCMState: one.LCMRunning,
			IPs: addrs("192.0.2.10", "2001:db8::10")},
		{ID: 102, Name: prefix + "def456", State: one.StateActive, LCMState: one.LCMRunning,
			IPs: addrs(otherIP)},
	}}
}

// spec describes one CSR; valid() is the request a pool kubelet sends.
type spec struct {
	cn, signer, user  string
	org, ou, dns, ips []string
	extraNames        []pkix.AttributeTypeAndValue
	emails            []string
	uris              []*url.URL
	groups            []string
	usages            []certv1.KeyUsage
	exp               *int32
	badSig            bool
	rsa               bool // sign with an RSA key instead of ECDSA
	request           []byte
	conditions        []certv1.CertificateSigningRequestCondition
	cert              []byte
	// raw16 encodes every IP SAN in 16 bytes; x509 would shorten an
	// IPv4-mapped address to 4.
	raw16 bool
}

// sanExtension builds a subjectAltName with DNS names and 16-byte IPs. Set
// in ExtraExtensions, it replaces the one x509 would generate.
func sanExtension(t *testing.T, dns, ips []string) pkix.Extension {
	t.Helper()
	var names []asn1.RawValue
	for _, d := range dns {
		names = append(names, asn1.RawValue{Class: asn1.ClassContextSpecific, Tag: 2,
			Bytes: []byte(d)})
	}
	for _, ip := range ips {
		names = append(names, asn1.RawValue{Class: asn1.ClassContextSpecific, Tag: 7,
			Bytes: net.ParseIP(ip).To16()})
	}
	val, err := asn1.Marshal(names)
	if err != nil {
		t.Fatal(err)
	}
	return pkix.Extension{Id: asn1.ObjectIdentifier{2, 5, 29, 17}, Value: val}
}

func valid() spec {
	return spec{
		cn: username, user: username, signer: certv1.KubeletServingSignerName,
		org: []string{"system:nodes"}, dns: []string{nodeName},
		ips:    []string{"192.0.2.10", "2001:db8::10"},
		groups: []string{"system:nodes", "system:authenticated"},
		usages: []certv1.KeyUsage{certv1.UsageDigitalSignature,
			certv1.UsageKeyEncipherment, certv1.UsageServerAuth},
	}
}

var created = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func (s spec) csr(t *testing.T) *certv1.CertificateSigningRequest {
	t.Helper()
	req := s.request
	if req == nil {
		tpl := &x509.CertificateRequest{
			Subject: pkix.Name{CommonName: s.cn, Organization: s.org,
				OrganizationalUnit: s.ou, ExtraNames: s.extraNames},
			DNSNames: s.dns, EmailAddresses: s.emails, URIs: s.uris,
		}
		for _, ip := range s.ips {
			tpl.IPAddresses = append(tpl.IPAddresses, net.ParseIP(ip))
		}
		if s.raw16 {
			tpl.DNSNames, tpl.IPAddresses = nil, nil
			tpl.ExtraExtensions = []pkix.Extension{sanExtension(t, s.dns, s.ips)}
		}
		var signer crypto.Signer = key
		if s.rsa {
			signer = rsaKey()
		}
		der, err := x509.CreateCertificateRequest(rand.Reader, tpl, signer)
		if err != nil {
			t.Fatal(err)
		}
		if s.badSig {
			// The last byte is in the signature: it still parses.
			der[len(der)-1] ^= 0xff
		}
		req = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})
	}
	return &certv1.CertificateSigningRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "csr-1", UID: types.UID("uid-1"),
			CreationTimestamp: metav1.NewTime(created)},
		Spec: certv1.CertificateSigningRequestSpec{
			Request: req, SignerName: s.signer, Username: s.user,
			Groups: s.groups, Usages: s.usages, ExpirationSeconds: s.exp,
		},
		Status: certv1.CertificateSigningRequestStatus{
			Conditions: s.conditions, Certificate: s.cert,
		},
	}
}

type env struct {
	t   *testing.T
	cs  *fake.Clientset
	a   *Approver
	vms *fakeListing
	now time.Time
}

func newEnvCfg(t *testing.T, cfg Config, objs ...runtime.Object) *env {
	t.Helper()
	e := &env{t: t, cs: fake.NewClientset(objs...), vms: listing(),
		now: created.Add(time.Minute)}
	a, err := New(cfg, e.cs, e.vms, minted(), slog.New(slog.DiscardHandler), nil)
	if err != nil {
		t.Fatal(err)
	}
	a.now = func() time.Time { return e.now }
	e.a = a
	return e
}

func newEnv(t *testing.T, objs ...runtime.Object) *env {
	t.Helper()
	return newEnvCfg(t, Config{Prefix: prefix, CallTimeout: time.Second, Serving: true}, objs...)
}

// writes returns every write the approver sent and fails the test on a
// Denied condition in any of them.
func (e *env) writes() []*certv1.CertificateSigningRequest {
	e.t.Helper()
	var out []*certv1.CertificateSigningRequest
	for _, act := range e.cs.Actions() {
		if act.GetVerb() == "get" || act.GetVerb() == "list" || act.GetVerb() == "watch" {
			continue
		}
		u, ok := act.(k8stesting.UpdateAction)
		if !ok {
			e.t.Fatalf("unexpected action %s %s", act.GetVerb(), act.GetResource())
		}
		csr := u.GetObject().(*certv1.CertificateSigningRequest)
		for _, c := range csr.Status.Conditions {
			if c.Type == certv1.CertificateDenied {
				e.t.Fatalf("a Denied condition was written: %+v", c)
			}
		}
		out = append(out, csr)
	}
	return out
}

func (e *env) rejected(reason string) float64 {
	return testutil.ToFloat64(e.a.m.Rejected.WithLabelValues(reason))
}

func i32(n int32) *int32 { return &n }

func TestHandle(t *testing.T) {
	cases := []struct {
		name   string
		mut    func(*spec)
		vms    func(*fakeListing)
		reason string // "" with approve false: ignored, nothing counted
		retry  bool
		ok     bool // approved
	}{
		{name: "valid", ok: true},
		{name: "nil expirationSeconds", mut: func(s *spec) { s.exp = nil }, ok: true},
		{name: "expirationSeconds at bound",
			mut: func(s *spec) { s.exp = i32(maxExpirationSeconds) }, ok: true},
		{name: "ip only", mut: func(s *spec) { s.dns = nil }, ok: true},
		{name: "ip only, another pool VM's ip",
			mut:    func(s *spec) { s.dns, s.ips = nil, []string{otherIP} },
			reason: ReasonIPMismatch},
		{name: "own dns name, another pool VM's ip",
			mut: func(s *spec) { s.ips = []string{otherIP} }, reason: ReasonIPMismatch},
		{name: "own ip plus another pool VM's ip",
			mut:    func(s *spec) { s.ips = []string{"192.0.2.10", otherIP} },
			reason: ReasonIPMismatch},
		{name: "ip outside the VM's NICs",
			mut: func(s *spec) { s.ips = []string{"203.0.113.5"} }, reason: ReasonIPMismatch},
		{name: "user not under the pool prefix", mut: func(s *spec) {
			s.user, s.cn, s.dns = "system:node:static-1", "system:node:static-1", []string{"static-1"}
		}},
		{name: "user not a node", mut: func(s *spec) { s.user = prefix + "abc123" }},
		{name: "wrong signer",
			mut: func(s *spec) { s.signer = certv1.KubeAPIServerClientKubeletSignerName }},
		{name: "cn is not the username",
			mut: func(s *spec) { s.cn = "system:node:" + prefix + "def456" }, reason: ReasonSubject},
		{name: "extra organization",
			mut:    func(s *spec) { s.org = []string{"system:nodes", "system:masters"} },
			reason: ReasonSubject},
		{name: "no organization", mut: func(s *spec) { s.org = nil }, reason: ReasonSubject},
		{name: "groups lack system:nodes",
			mut: func(s *spec) { s.groups = []string{"system:authenticated"} }, reason: ReasonGroups},
		{name: "client auth usage", mut: func(s *spec) {
			s.usages = append(s.usages, certv1.UsageClientAuth)
		}, reason: ReasonUsages},
		{name: "no server auth usage", mut: func(s *spec) {
			s.usages = []certv1.KeyUsage{certv1.UsageDigitalSignature}
		}, reason: ReasonUsages},
		{name: "server auth alone", mut: func(s *spec) {
			s.usages = []certv1.KeyUsage{certv1.UsageServerAuth}
		}, reason: ReasonUsages},
		{name: "key encipherment without digital signature", mut: func(s *spec) {
			s.usages = []certv1.KeyUsage{certv1.UsageKeyEncipherment, certv1.UsageServerAuth}
		}, reason: ReasonUsages},
		{name: "digital signature and server auth", mut: func(s *spec) {
			s.usages = []certv1.KeyUsage{certv1.UsageDigitalSignature, certv1.UsageServerAuth}
		}, ok: true},
		// x509 writes a mapped address in 4 bytes: it is the IPv4 address.
		{name: "ipv4-mapped ip SAN of the VM", mut: func(s *spec) {
			s.ips = []string{"::ffff:192.0.2.10"}
		}, ok: true},
		{name: "ipv4-mapped ip SAN of another pool VM", mut: func(s *spec) {
			s.ips = []string{"::ffff:" + otherIP}
		}, reason: ReasonIPMismatch},
		{name: "16-byte ipv6 ip SAN of the VM", mut: func(s *spec) {
			s.ips, s.raw16 = []string{"2001:db8::10"}, true
		}, ok: true},
		{name: "no SANs", mut: func(s *spec) { s.dns, s.ips = nil, nil }, reason: ReasonSANs},
		{name: "dns only", mut: func(s *spec) { s.ips = nil }, reason: ReasonSANs},
		{name: "email SAN",
			mut: func(s *spec) { s.emails = []string{"a@example.com"} }, reason: ReasonSANs},
		{name: "uri SAN", mut: func(s *spec) {
			s.uris = []*url.URL{{Scheme: "spiffe", Host: "example.org", Path: "/x"}}
		}, reason: ReasonSANs},
		{name: "two dns SANs",
			mut: func(s *spec) { s.dns = []string{nodeName, nodeName + ".example"} }, reason: ReasonSANs},
		{name: "dns SAN is not the node name",
			mut: func(s *spec) { s.dns = []string{prefix + "def456"} }, reason: ReasonSANs},
		{name: "expirationSeconds over bound",
			mut: func(s *spec) { s.exp = i32(maxExpirationSeconds + 1) }, reason: ReasonExpiration},
		{name: "invalid signature", mut: func(s *spec) { s.badSig = true }, reason: ReasonInvalidRequest},
		{name: "not PEM", mut: func(s *spec) { s.request = []byte("junk") }, reason: ReasonInvalidRequest},
		{name: "duplicate VM names", vms: func(f *fakeListing) {
			f.vms = append(f.vms, one.VM{ID: 103, Name: nodeName, State: one.StateActive,
				IPs: addrs("192.0.2.10", "2001:db8::10")})
		}, reason: ReasonVMNotUnique},
		{name: "VM not active", vms: func(f *fakeListing) {
			f.vms[0].State, f.vms[0].LCMState = one.StatePending, 0
		}, reason: ReasonVMNotActive, retry: true},
		{name: "VM terminated by the provider", vms: func(f *fakeListing) {
			f.vms[0].State, f.vms[0].LCMState = one.StateDone, 0
		}, reason: ReasonVMNotActive, retry: true},
		{name: "VM in EPILOG", vms: func(f *fakeListing) { f.vms[0].LCMState = one.LCMEpilog },
			reason: ReasonVMNotActive, retry: true},
		{name: "VM in SHUTDOWN", vms: func(f *fakeListing) { f.vms[0].LCMState = one.LCMShutdown },
			reason: ReasonVMNotActive, retry: true},
		{name: "VM in CLEANUP_DELETE",
			vms:    func(f *fakeListing) { f.vms[0].LCMState = one.LCMCleanupDel },
			reason: ReasonVMNotActive, retry: true},
		{name: "VM in BOOT_FAILURE", vms: func(f *fakeListing) { f.vms[0].LCMState = 36 },
			reason: ReasonVMNotActive, retry: true},
		{name: "VM not listed yet", vms: func(f *fakeListing) { f.vms = f.vms[1:] },
			reason: ReasonVMNotFound, retry: true},
		{name: "stale listing", vms: func(f *fakeListing) { f.fresh = false },
			reason: ReasonListingStale, retry: true},
		{name: "already approved", mut: func(s *spec) {
			s.conditions = []certv1.CertificateSigningRequestCondition{
				{Type: certv1.CertificateApproved, Status: corev1.ConditionTrue}}
		}},
		{name: "already denied", mut: func(s *spec) {
			s.conditions = []certv1.CertificateSigningRequestCondition{
				{Type: certv1.CertificateDenied, Status: corev1.ConditionTrue}}
		}},
		{name: "already issued", mut: func(s *spec) { s.cert = []byte("x") }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := valid()
			if c.mut != nil {
				c.mut(&s)
			}
			csr := s.csr(t)
			e := newEnv(t, csr)
			if c.vms != nil {
				c.vms(e.vms)
			}
			retry := e.a.handle(context.Background(), csr)
			w := e.writes()
			if retry != c.retry {
				t.Fatalf("retry = %v, want %v", retry, c.retry)
			}
			if c.ok {
				if len(w) != 1 {
					t.Fatalf("%d writes, want one approval", len(w))
				}
				cond := w[0].Status.Conditions[len(w[0].Status.Conditions)-1]
				if cond.Type != certv1.CertificateApproved || cond.Status != corev1.ConditionTrue ||
					cond.Reason != approveReason {
					t.Fatalf("condition %+v", cond)
				}
				if testutil.ToFloat64(e.a.m.Approved) != 1 {
					t.Fatal("approved counter not incremented")
				}
				return
			}
			if len(w) != 0 {
				t.Fatalf("%d writes for a request that must stay Pending", len(w))
			}
			for _, r := range reasons {
				want := 0.0
				if r == c.reason && !c.retry {
					want = 1
				}
				if got := e.rejected(r); got != want {
					t.Errorf("rejected{%s} = %v, want %v", r, got, want)
				}
			}
			if c.reason == "" && e.vms.calls != 0 {
				t.Fatal("an ignored request read the listing")
			}
		})
	}
}

// A retryable reason stops being retried 10 minutes after creation; the
// request stays Pending and is reported once.
func TestGiveUpAfterWindow(t *testing.T) {
	csr := valid().csr(t)
	e := newEnv(t, csr)
	e.vms.fresh = false
	if !e.a.handle(context.Background(), csr) {
		t.Fatal("stale listing inside the window must retry")
	}
	e.now = created.Add(giveUpAfter)
	if e.a.handle(context.Background(), csr) {
		t.Fatal("must give up after the window")
	}
	if e.a.handle(context.Background(), csr); e.rejected(ReasonListingStale) != 1 {
		t.Fatalf("rejected{listing_stale} = %v, want 1", e.rejected(ReasonListingStale))
	}
	if len(e.writes()) != 0 {
		t.Fatal("a given up request was written")
	}
	// Once the CSR is deleted, a new one with the same name is handled again.
	e.a.forget(csr)
	e.vms.fresh = true
	e.now = created.Add(time.Minute)
	if e.a.handle(context.Background(), csr); len(e.writes()) != 1 {
		t.Fatal("request not approved after its done mark was dropped")
	}
}

// Whether x509 parses a 16-byte IPv4-mapped SAN depends on the Go release.
// Either way, only the VM's own address may be approved.
func TestSixteenByteMappedSAN(t *testing.T) {
	for _, c := range []struct {
		ip     string
		mayApp bool
	}{{"::ffff:192.0.2.10", true}, {"::ffff:" + otherIP, false}} {
		s := valid()
		s.ips, s.raw16 = []string{c.ip}, true
		e := newEnv(t, s.csr(t))
		e.a.handle(context.Background(), s.csr(t))
		approved := len(e.writes()) == 1
		parseFail := e.rejected(ReasonInvalidRequest) == 1
		if approved && !c.mayApp {
			t.Fatalf("%s: approved another VM's address", c.ip)
		}
		if !approved && !parseFail && c.mayApp {
			t.Fatalf("%s: neither approved nor a parse failure", c.ip)
		}
	}
}

// A permanent rejection is counted once, however often the CSR is seen.
func TestRejectionCountedOnce(t *testing.T) {
	s := valid()
	s.ips = []string{otherIP}
	csr := s.csr(t)
	e := newEnv(t, csr)
	for range 3 {
		e.a.handle(context.Background(), csr)
	}
	if got := e.rejected(ReasonIPMismatch); got != 1 {
		t.Fatalf("rejected{ip_mismatch} = %v, want 1", got)
	}
}

func TestConflictRetries(t *testing.T) {
	csr := valid().csr(t)
	e := newEnv(t, csr)
	conflicts := 1
	e.cs.PrependReactor("update", "certificatesigningrequests",
		func(k8stesting.Action) (bool, runtime.Object, error) {
			if conflicts == 0 {
				return false, nil, nil
			}
			conflicts--
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Group: "certificates.k8s.io", Resource: "certificatesigningrequests"},
				csr.Name, nil)
		})
	if !e.a.handle(context.Background(), csr) {
		t.Fatal("a conflict must retry")
	}
	if testutil.ToFloat64(e.a.m.Approved) != 0 || testutil.ToFloat64(e.a.m.Errors) != 0 {
		t.Fatal("a conflict is neither an approval nor an error")
	}
	if e.a.handle(context.Background(), csr) {
		t.Fatal("second attempt must succeed")
	}
	if testutil.ToFloat64(e.a.m.Approved) != 1 {
		t.Fatal("not approved on retry")
	}
}

func TestAPIErrorCountedAndRetried(t *testing.T) {
	csr := valid().csr(t)
	e := newEnv(t, csr)
	e.cs.PrependReactor("update", "certificatesigningrequests",
		func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(context.DeadlineExceeded)
		})
	if !e.a.handle(context.Background(), csr) {
		t.Fatal("an API error inside the window must retry")
	}
	if testutil.ToFloat64(e.a.m.Errors) != 1 {
		t.Fatal("errors counter not incremented")
	}
	e.now = created.Add(giveUpAfter)
	if e.a.handle(context.Background(), csr) {
		t.Fatal("an API error after the window must give up")
	}
}

// A stale cached copy seen again after the approval is neither written
// again nor counted as a rejection, even if the listing changed meanwhile.
func TestApprovedNotDecidedAgain(t *testing.T) {
	csr := valid().csr(t)
	e := newEnv(t, csr)
	if e.a.handle(context.Background(), csr) {
		t.Fatal("approval must not retry")
	}
	e.vms.vms = e.vms.vms[1:]
	if e.a.handle(context.Background(), csr) {
		t.Fatal("an approved request must not be retried")
	}
	if n := len(e.writes()); n != 1 {
		t.Fatalf("%d writes, want 1", n)
	}
	for _, r := range reasons {
		if got := e.rejected(r); got != 0 {
			t.Errorf("rejected{%s} = %v after an approval", r, got)
		}
	}
}

// RBAC or an admission policy refusing the approval is final: counted once,
// not retried, and the request is not decided again.
func TestRefusedApprovalIsTerminal(t *testing.T) {
	gr := schema.GroupResource{Group: "certificates.k8s.io", Resource: "certificatesigningrequests"}
	for name, err := range map[string]error{
		"forbidden": apierrors.NewForbidden(gr, "csr-1", context.Canceled),
		"invalid":   apierrors.NewInvalid(schema.GroupKind{Group: gr.Group, Kind: "CertificateSigningRequest"}, "csr-1", nil),
	} {
		t.Run(name, func(t *testing.T) {
			csr := valid().csr(t)
			e := newEnv(t, csr)
			calls := 0
			e.cs.PrependReactor("update", "certificatesigningrequests",
				func(k8stesting.Action) (bool, runtime.Object, error) {
					calls++
					return true, nil, err
				})
			for range 2 {
				if e.a.handle(context.Background(), csr) {
					t.Fatal("a refused approval must not retry")
				}
			}
			if calls != 1 || testutil.ToFloat64(e.a.m.Errors) != 1 ||
				testutil.ToFloat64(e.a.m.Approved) != 0 {
				t.Fatalf("calls %d errors %v", calls, testutil.ToFloat64(e.a.m.Errors))
			}
		})
	}
}

// Conflicts until the window closes end in one counted error.
func TestConflictGiveUpCountsError(t *testing.T) {
	csr := valid().csr(t)
	e := newEnv(t, csr)
	e.cs.PrependReactor("update", "certificatesigningrequests",
		func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewConflict(schema.GroupResource{
				Group: "certificates.k8s.io", Resource: "certificatesigningrequests"}, csr.Name, nil)
		})
	e.now = created.Add(giveUpAfter)
	if e.a.handle(context.Background(), csr) {
		t.Fatal("a conflict after the window must give up")
	}
	if got := testutil.ToFloat64(e.a.m.Errors); got != 1 {
		t.Fatalf("errors = %v, want 1", got)
	}
}

// Items drained from the queue after cancellation are dropped quietly.
func TestCancelledContextSkips(t *testing.T) {
	csr := valid().csr(t)
	e := newEnv(t, csr)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if e.a.handle(ctx, csr) {
		t.Fatal("must not retry after cancellation")
	}
	if len(e.writes()) != 0 || e.vms.calls != 0 || testutil.ToFloat64(e.a.m.Errors) != 0 {
		t.Fatal("a request was evaluated after cancellation")
	}
	if e.a.handle(context.Background(), csr); len(e.writes()) != 1 {
		t.Fatal("a skipped request must still be approvable later")
	}
}

func TestConfigValidate(t *testing.T) {
	for _, c := range []Config{
		{Prefix: prefix, CallTimeout: time.Second, Serving: true},
		{Prefix: prefix, CallTimeout: time.Second, Client: true, TokenGroups: []string{poolGroup}},
	} {
		if c.Validate() != nil {
			t.Fatalf("%+v: valid config refused", c)
		}
	}
	for _, c := range []Config{
		{CallTimeout: time.Second, Serving: true},
		{Prefix: prefix, Serving: true},
		{Prefix: prefix, CallTimeout: time.Second},
		{Prefix: prefix, CallTimeout: time.Second, Client: true},
	} {
		if c.Validate() == nil {
			t.Errorf("%+v: want error", c)
		}
	}
}

// Run approves a valid pool CSR through the informer and work queue, and
// returns once ctx is done.
func TestRunApproves(t *testing.T) {
	good := valid().csr(t)
	s := valid()
	s.ips = []string{otherIP}
	bad := s.csr(t)
	bad.Name, bad.UID = "csr-2", "uid-2"
	e := newEnv(t, good, bad)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.a.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for testutil.ToFloat64(e.a.m.Approved) != 1 || e.rejected(ReasonIPMismatch) != 1 {
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("approved %v, rejected %v", testutil.ToFloat64(e.a.m.Approved),
				e.rejected(ReasonIPMismatch))
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	w := e.writes()
	if len(w) != 1 || w[0].Name != good.Name {
		t.Fatalf("writes: %d", len(w))
	}
}

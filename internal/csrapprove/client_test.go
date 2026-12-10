package csrapprove

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509/pkix"
	"encoding/asn1"
	"log/slog"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	certv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const (
	poolGroup  = "system:bootstrappers:one-autoscaler"
	tokenID    = "abc123"
	otherToken = "def456" // minted for the other pool VM
	otherVM    = prefix + "def456"
)

var rsaKey = sync.OnceValue(func() *rsa.PrivateKey {
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	return k
})

// fakeTokens stands in for bootstrap.Registry.
type fakeTokens map[string]tokenRecord

func (f fakeTokens) Lookup(id string) (string, time.Time, bool) {
	r, ok := f[id]
	return r.vm, r.minted, ok
}

// minted holds the pool tokens, minted ten seconds before the requests.
func minted() fakeTokens {
	at := created.Add(-10 * time.Second)
	return fakeTokens{
		tokenID:     {vm: nodeName, minted: at, known: true},
		otherToken:  {vm: otherVM, minted: at, known: true},
		"reused":    {vm: nodeName, minted: created.Add(mintSkew + time.Second), known: true},
		"skewed":    {vm: nodeName, minted: created.Add(mintSkew), known: true},
		"nopool":    {vm: "static-1", minted: at, known: true},
		"staticvm1": {vm: "static-" + nodeName, minted: at, known: true},
	}
}

// validClient is the node client request a pool kubelet sends with its
// bootstrap token.
func validClient() spec {
	return spec{
		cn: username, user: "system:bootstrap:" + tokenID,
		signer: certv1.KubeAPIServerClientKubeletSignerName,
		org:    []string{"system:nodes"},
		groups: []string{"system:bootstrappers", poolGroup, "system:authenticated"},
		usages: []certv1.KeyUsage{certv1.UsageDigitalSignature,
			certv1.UsageKeyEncipherment, certv1.UsageClientAuth},
	}
}

func newClientEnv(t *testing.T, csr *certv1.CertificateSigningRequest) *env {
	t.Helper()
	return newEnvCfg(t, Config{Prefix: prefix, CallTimeout: time.Second,
		Client: true, TokenGroups: []string{poolGroup}}, csr)
}

func TestHandleClient(t *testing.T) {
	cases := []struct {
		name   string
		mut    func(*spec)
		age    time.Duration // since creation; default one minute
		reason string        // "" with ok false: ignored, nothing counted
		ok     bool
	}{
		{name: "valid ecdsa", ok: true},
		{name: "valid rsa", mut: func(s *spec) { s.rsa = true }, ok: true},
		{name: "no key encipherment", mut: func(s *spec) {
			s.usages = []certv1.KeyUsage{certv1.UsageDigitalSignature, certv1.UsageClientAuth}
		}, ok: true},
		{name: "client auth alone", mut: func(s *spec) {
			s.usages = []certv1.KeyUsage{certv1.UsageClientAuth}
		}, reason: ReasonUsages},
		{name: "client auth and key encipherment", mut: func(s *spec) {
			s.usages = []certv1.KeyUsage{certv1.UsageKeyEncipherment, certv1.UsageClientAuth}
		}, reason: ReasonUsages},
		{name: "token minted after the request", mut: func(s *spec) {
			s.user = "system:bootstrap:reused"
		}, reason: ReasonStaleToken},
		{name: "token minted within the skew after the request", mut: func(s *spec) {
			s.user = "system:bootstrap:skewed"
		}, ok: true},
		{name: "token VM outside the pool prefix", mut: func(s *spec) {
			s.user, s.cn = "system:bootstrap:nopool", "system:node:static-1"
		}, reason: ReasonSubject},
		{name: "token VM with the prefix inside its name", mut: func(s *spec) {
			s.user, s.cn = "system:bootstrap:staticvm1", "system:node:static-"+nodeName
		}, reason: ReasonSubject},
		{name: "expirationSeconds at bound",
			mut: func(s *spec) { s.exp = i32(maxExpirationSeconds) }, ok: true},
		{name: "unknown token id in the pool group",
			mut: func(s *spec) { s.user = "system:bootstrap:zzzzzz" }, reason: ReasonUnknownToken},
		{name: "unknown token id outside the pool group", mut: func(s *spec) {
			s.user = "system:bootstrap:zzzzzz"
			s.groups = []string{"system:bootstrappers", "system:bootstrappers:nodes"}
		}},
		{name: "cn of a static node",
			mut: func(s *spec) { s.cn = "system:node:static-1" }, reason: ReasonSubject},
		{name: "cn of another pool VM",
			mut: func(s *spec) { s.cn = "system:node:" + otherVM }, reason: ReasonSubject},
		{name: "other pool VM's token asks for this node",
			mut: func(s *spec) { s.user = "system:bootstrap:" + otherToken }, reason: ReasonSubject},
		{name: "other pool VM's token for its own node", mut: func(s *spec) {
			s.user, s.cn = "system:bootstrap:"+otherToken, "system:node:"+otherVM
		}, ok: true},
		{name: "bare node name as cn", mut: func(s *spec) { s.cn = nodeName }, reason: ReasonSubject},
		{name: "wrong organization",
			mut: func(s *spec) { s.org = []string{"system:masters"} }, reason: ReasonSubject},
		{name: "extra organization",
			mut:    func(s *spec) { s.org = []string{"system:nodes", "system:masters"} },
			reason: ReasonSubject},
		{name: "no organization", mut: func(s *spec) { s.org = nil }, reason: ReasonSubject},
		{name: "organizational unit",
			mut: func(s *spec) { s.ou = []string{"x"} }, reason: ReasonSubject},
		// x509 drops the cn field for a CN in ExtraNames and parses the last
		// one as the common name, so this one passes the name check.
		{name: "second common name", mut: func(s *spec) {
			cn := asn1.ObjectIdentifier{2, 5, 4, 3}
			s.extraNames = []pkix.AttributeTypeAndValue{
				{Type: cn, Value: "system:node:" + otherVM}, {Type: cn, Value: username}}
		}, reason: ReasonSubject},
		{name: "second organization attribute", mut: func(s *spec) {
			s.org = nil
			o := asn1.ObjectIdentifier{2, 5, 4, 10}
			s.extraNames = []pkix.AttributeTypeAndValue{
				{Type: o, Value: "system:nodes"}, {Type: o, Value: "system:nodes"}}
		}, reason: ReasonSubject},
		{name: "organization as an extra name", mut: func(s *spec) {
			s.org = nil
			s.extraNames = []pkix.AttributeTypeAndValue{
				{Type: asn1.ObjectIdentifier{2, 5, 4, 10}, Value: "system:nodes"}}
		}, ok: true},
		{name: "unknown subject attribute", mut: func(s *spec) {
			s.extraNames = []pkix.AttributeTypeAndValue{
				{Type: asn1.ObjectIdentifier{2, 5, 4, 5}, Value: "1"}}
		}, reason: ReasonSubject},
		{name: "dns SAN", mut: func(s *spec) { s.dns = []string{nodeName} }, reason: ReasonSANs},
		{name: "ip SAN", mut: func(s *spec) { s.ips = []string{"192.0.2.10"} }, reason: ReasonSANs},
		{name: "email SAN",
			mut: func(s *spec) { s.emails = []string{"a@example.com"} }, reason: ReasonSANs},
		{name: "uri SAN", mut: func(s *spec) {
			s.uris = []*url.URL{{Scheme: "spiffe", Host: "example.org", Path: "/x"}}
		}, reason: ReasonSANs},
		{name: "server auth usage", mut: func(s *spec) {
			s.usages = append(s.usages, certv1.UsageServerAuth)
		}, reason: ReasonUsages},
		{name: "no client auth usage", mut: func(s *spec) {
			s.usages = []certv1.KeyUsage{certv1.UsageDigitalSignature, certv1.UsageKeyEncipherment}
		}, reason: ReasonUsages},
		{name: "expirationSeconds over bound",
			mut: func(s *spec) { s.exp = i32(maxExpirationSeconds + 1) }, reason: ReasonExpiration},
		{name: "invalid signature", mut: func(s *spec) { s.badSig = true }, reason: ReasonInvalidRequest},
		{name: "not PEM", mut: func(s *spec) { s.request = []byte("junk") }, reason: ReasonInvalidRequest},
		{name: "known token without the pool group", mut: func(s *spec) {
			s.groups = []string{"system:bootstrappers", "system:authenticated"}
		}, reason: ReasonGroups},
		{name: "outside the give-up window", age: giveUpAfter, reason: ReasonTooOld},
		{name: "username is a node", mut: func(s *spec) { s.user = username }},
		{name: "username is a service account",
			mut: func(s *spec) { s.user = "system:serviceaccount:kube-system:x" }},
		{name: "wrong signer", mut: func(s *spec) { s.signer = certv1.KubeletServingSignerName }},
		{name: "generic client signer",
			mut: func(s *spec) { s.signer = certv1.KubeAPIServerClientSignerName }},
		{name: "already approved", mut: func(s *spec) {
			s.conditions = []certv1.CertificateSigningRequestCondition{
				{Type: certv1.CertificateApproved, Status: corev1.ConditionTrue}}
		}},
		{name: "already denied", mut: func(s *spec) {
			s.conditions = []certv1.CertificateSigningRequestCondition{
				{Type: certv1.CertificateDenied, Status: corev1.ConditionTrue}}
		}},
		{name: "already failed", mut: func(s *spec) {
			s.conditions = []certv1.CertificateSigningRequestCondition{
				{Type: certv1.CertificateFailed, Status: corev1.ConditionTrue}}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := validClient()
			if c.mut != nil {
				c.mut(&s)
			}
			csr := s.csr(t)
			e := newClientEnv(t, csr)
			if c.age != 0 {
				e.now = created.Add(c.age)
			}
			if e.a.handle(context.Background(), csr) {
				t.Fatal("a client request is never retried")
			}
			w := e.writes()
			if c.ok {
				if len(w) != 1 {
					t.Fatalf("%d writes, want one approval", len(w))
				}
				cond := w[0].Status.Conditions[len(w[0].Status.Conditions)-1]
				if cond.Type != certv1.CertificateApproved || cond.Status != corev1.ConditionTrue ||
					cond.Reason != approveReason || cond.Message == "" {
					t.Fatalf("condition %+v", cond)
				}
				if testutil.ToFloat64(e.a.m.ClientApproved) != 1 ||
					testutil.ToFloat64(e.a.m.Approved) != 0 {
					t.Fatal("client approval counted wrongly")
				}
				return
			}
			if len(w) != 0 {
				t.Fatalf("%d writes for a request that must stay Pending", len(w))
			}
			for _, r := range clientReasons {
				want := 0.0
				if r == c.reason {
					want = 1
				}
				if got := testutil.ToFloat64(e.a.m.ClientRejected.WithLabelValues(r)); got != want {
					t.Errorf("client rejected{%s} = %v, want %v", r, got, want)
				}
			}
			for _, r := range reasons {
				if e.rejected(r) != 0 {
					t.Errorf("serving rejected{%s} counted for a client request", r)
				}
			}
		})
	}
}

// The approval names the provider and the VM the token was minted for.
func TestClientApprovalMessage(t *testing.T) {
	csr := validClient().csr(t)
	e := newClientEnv(t, csr)
	e.a.handle(context.Background(), csr)
	w := e.writes()
	if len(w) != 1 {
		t.Fatalf("%d writes", len(w))
	}
	want := "one-autoscaler-provider minted the bootstrap token for VM " + nodeName
	if got := w[0].Status.Conditions[0].Message; got != want {
		t.Fatalf("message %q, want %q", got, want)
	}
}

func TestClientRejectionCountedOnce(t *testing.T) {
	s := validClient()
	s.cn = "system:node:" + otherVM
	csr := s.csr(t)
	e := newClientEnv(t, csr)
	for range 3 {
		e.a.handle(context.Background(), csr)
	}
	if got := testutil.ToFloat64(e.a.m.ClientRejected.WithLabelValues(ReasonSubject)); got != 1 {
		t.Fatalf("client rejected{subject} = %v, want 1", got)
	}
}

// A client approval write still failing when the window closes is a
// give-up counted in errors, not a too_old rejection.
func TestClientWriteGiveUp(t *testing.T) {
	gr := schema.GroupResource{Group: "certificates.k8s.io", Resource: "certificatesigningrequests"}
	for _, c := range []struct {
		name   string
		err    error
		errors float64 // after the give-up
	}{
		{"transient", apierrors.NewInternalError(context.DeadlineExceeded), 1},
		{"conflict", apierrors.NewConflict(gr, "csr-1", nil), 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			csr := validClient().csr(t)
			e := newClientEnv(t, csr)
			e.cs.PrependReactor("update", "certificatesigningrequests",
				func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, c.err })
			if !e.a.handle(context.Background(), csr) {
				t.Fatal("a failed write inside the window must retry")
			}
			e.now = created.Add(giveUpAfter)
			if e.a.handle(context.Background(), csr) {
				t.Fatal("must give up after the window")
			}
			e.a.handle(context.Background(), csr)
			if got := testutil.ToFloat64(e.a.m.Errors); got != c.errors {
				t.Fatalf("errors = %v, want %v", got, c.errors)
			}
			for _, r := range clientReasons {
				if got := testutil.ToFloat64(e.a.m.ClientRejected.WithLabelValues(r)); got != 0 {
					t.Errorf("client rejected{%s} = %v after a write give-up", r, got)
				}
			}
			if n := len(e.writes()); n != 1 {
				t.Fatalf("%d write attempts, want 1", n)
			}
		})
	}
}

// With only serving approval on, a client CSR of a pool token is ignored.
func TestServingOnlyIgnoresClientCSR(t *testing.T) {
	csr := validClient().csr(t)
	e := newEnv(t, csr)
	if e.a.handle(context.Background(), csr) {
		t.Fatal("must not retry")
	}
	if len(e.writes()) != 0 || e.vms.calls != 0 {
		t.Fatal("a client CSR was evaluated with client approval off")
	}
	for _, r := range clientReasons {
		if testutil.ToFloat64(e.a.m.ClientRejected.WithLabelValues(r)) != 0 {
			t.Errorf("client rejected{%s} counted", r)
		}
	}
	for _, r := range reasons {
		if e.rejected(r) != 0 {
			t.Errorf("serving rejected{%s} counted", r)
		}
	}
}

func TestNewClientNeedsTokens(t *testing.T) {
	cfg := Config{Prefix: prefix, CallTimeout: time.Second, Client: true,
		TokenGroups: []string{poolGroup}}
	if _, err := New(cfg, fake.NewClientset(), listing(), nil,
		slog.New(slog.DiscardHandler), nil); err == nil {
		t.Fatal("client approval without a registry: want error")
	}
}

// With both signers on, Run approves one request of each through the
// informers and the shared work queue.
func TestRunApprovesBothSigners(t *testing.T) {
	serving := valid().csr(t)
	client := validClient().csr(t)
	client.Name, client.UID = "csr-2", "uid-2"
	e := &env{t: t, cs: fake.NewClientset(serving, client), vms: listing(),
		now: created.Add(time.Minute)}
	a, err := New(Config{Prefix: prefix, CallTimeout: time.Second, Serving: true,
		Client: true, TokenGroups: []string{poolGroup}}, e.cs, e.vms, minted(),
		slog.New(slog.DiscardHandler), nil)
	if err != nil {
		t.Fatal(err)
	}
	a.now = func() time.Time { return e.now }
	e.a = a
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { a.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for testutil.ToFloat64(a.m.Approved) != 1 || testutil.ToFloat64(a.m.ClientApproved) != 1 {
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("approved %v, client approved %v", testutil.ToFloat64(a.m.Approved),
				testutil.ToFloat64(a.m.ClientApproved))
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if n := len(e.writes()); n != 2 {
		t.Fatalf("%d writes, want 2", n)
	}
}

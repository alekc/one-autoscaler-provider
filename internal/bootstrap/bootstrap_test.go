package bootstrap

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

var t0 = time.Date(2026, 12, 7, 10, 0, 0, 123456789, time.UTC)

func newMinter(cs *fake.Clientset, ttl time.Duration, log *slog.Logger) *Minter {
	return New(cs.CoreV1().Secrets(Namespace), ttl,
		[]string{"system:bootstrappers:nodes", "system:bootstrappers:pool-a"},
		log, func() time.Time { return t0 })
}

func created(t *testing.T, cs *fake.Clientset) []*corev1.Secret {
	t.Helper()
	var out []*corev1.Secret
	for _, a := range cs.Actions() {
		if a.GetVerb() != "create" {
			t.Fatalf("unexpected %s action", a.GetVerb())
		}
		out = append(out, a.(clienttesting.CreateAction).GetObject().(*corev1.Secret))
	}
	return out
}

func TestMintSecretShape(t *testing.T) {
	cs := fake.NewSimpleClientset()
	tok, err := newMinter(cs, 20*time.Minute, nil).Mint(context.Background(), 4242, "pool-a-4242")
	if err != nil {
		t.Fatal(err)
	}
	secs := created(t, cs)
	if len(secs) != 1 {
		t.Fatalf("%d creates, want 1", len(secs))
	}
	s := secs[0]
	if s.Name != "bootstrap-token-"+tok.ID || s.Namespace != "kube-system" ||
		s.Type != "bootstrap.kubernetes.io/token" {
		t.Fatalf("bad identity: %s/%s %s", s.Namespace, s.Name, s.Type)
	}
	if len(s.StringData) != 0 || s.GenerateName != "" ||
		len(s.Finalizers) != 0 || len(s.OwnerReferences) != 0 {
		t.Fatalf("forbidden fields set: %+v", s.ObjectMeta)
	}
	if len(s.Labels) != 1 || s.Labels["app.kubernetes.io/managed-by"] != "one-autoscaler-provider" {
		t.Fatalf("labels: %v", s.Labels)
	}
	if len(s.Annotations) != 1 || s.Annotations["one-autoscaler-provider/vm-id"] != "4242" {
		t.Fatalf("annotations: %v", s.Annotations)
	}
	want := map[string]string{
		"token-id":                       tok.ID,
		"token-secret":                   strings.TrimPrefix(tok.Value(), tok.ID+"."),
		"expiration":                     "2026-12-07T10:20:00Z",
		"usage-bootstrap-authentication": "true",
		"auth-extra-groups":              "system:bootstrappers:nodes,system:bootstrappers:pool-a",
		"description":                    "one-autoscaler-provider VM 4242",
	}
	if len(s.Data) != len(want) {
		t.Fatalf("keys: %v", s.Data)
	}
	for k, v := range want {
		if string(s.Data[k]) != v {
			t.Errorf("%s = %q, want %q", k, s.Data[k], v)
		}
	}
	if !tok.Expires.Equal(t0.Add(20 * time.Minute).Truncate(time.Second)) {
		t.Errorf("expires %s", tok.Expires)
	}
}

func TestMintFormats(t *testing.T) {
	idRe := regexp.MustCompile(`^[a-z0-9]{6}$`)
	secRe := regexp.MustCompile(`^[a-z0-9]{16}$`)
	seen := map[string]bool{}
	for range 200 {
		cs := fake.NewSimpleClientset()
		tok, err := newMinter(cs, time.Hour, nil).Mint(context.Background(), 1, "pool-a-one")
		if err != nil {
			t.Fatal(err)
		}
		_, sec, ok := strings.Cut(tok.Value(), ".")
		if !ok || !idRe.MatchString(tok.ID) || !secRe.MatchString(sec) {
			t.Fatalf("bad token format %q", tok.ID)
		}
		seen[sec] = true
	}
	if len(seen) < 199 {
		t.Fatalf("secrets repeat: %d distinct of 200", len(seen))
	}
}

func clashing(n int) *fake.Clientset {
	cs := fake.NewSimpleClientset()
	left := n
	cs.PrependReactor("create", "secrets",
		func(clienttesting.Action) (bool, runtime.Object, error) {
			if left == 0 {
				return false, nil, nil
			}
			left--
			return true, nil, apierrors.NewAlreadyExists(
				schema.GroupResource{Resource: "secrets"}, "x")
		})
	return cs
}

func TestMintRetriesOnAlreadyExists(t *testing.T) {
	cs := clashing(2)
	tok, err := newMinter(cs, time.Hour, nil).Mint(context.Background(), 7, "pool-a-seven")
	if err != nil {
		t.Fatal(err)
	}
	secs := created(t, cs)
	if len(secs) != 3 {
		t.Fatalf("%d attempts, want 3", len(secs))
	}
	ids := map[string]bool{}
	for _, s := range secs {
		ids[string(s.Data["token-id"])] = true
	}
	if len(ids) != 3 || !ids[tok.ID] {
		t.Fatalf("ids not fresh per attempt: %v", ids)
	}
}

func TestMintRetryExhaustion(t *testing.T) {
	cs := clashing(10)
	_, err := newMinter(cs, time.Hour, nil).Mint(context.Background(), 7, "pool-a-seven")
	if err == nil {
		t.Fatal("want an error")
	}
	if n := len(created(t, cs)); n != 3 {
		t.Fatalf("%d attempts, want 3", n)
	}
}

func TestMintOtherErrorIsNotRetried(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cs.PrependReactor("create", "secrets",
		func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(
				schema.GroupResource{Resource: "secrets"}, "x", errors.New("no"))
		})
	if _, err := newMinter(cs, time.Hour, nil).Mint(context.Background(), 7, "pool-a-seven"); err == nil ||
		!strings.Contains(err.Error(), "Forbidden") {
		t.Fatalf("want the Forbidden reason, got %v", err)
	}
	if n := len(cs.Actions()); n != 1 {
		t.Fatalf("%d attempts, want 1", n)
	}
}

func TestMintLogsNoSecret(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, nil))
	cs := fake.NewSimpleClientset()
	tok, err := newMinter(cs, time.Hour, log).Mint(context.Background(), 9, "pool-a-nine")
	if err != nil {
		t.Fatal(err)
	}
	_, sec, _ := strings.Cut(tok.Value(), ".")
	out := buf.String()
	if strings.Contains(out, sec) || strings.Contains(out, tok.Value()) {
		t.Fatalf("secret in log: %s", out)
	}
	for _, w := range []string{tok.ID, "2026-12-07T11:00:00Z", `"vm":9`} {
		if !strings.Contains(out, w) {
			t.Errorf("log lacks %s: %s", w, out)
		}
	}
	if tok.String() != tok.ID {
		t.Error("String must be the id only")
	}
}

func TestMintErrorDropsTheAPIMessage(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cs.PrependReactor("create", "secrets",
		func(a clienttesting.Action) (bool, runtime.Object, error) {
			s := a.(clienttesting.CreateAction).GetObject().(*corev1.Secret)
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"},
				"x", errors.New("admission denied: "+string(s.Data["token-secret"])))
		})
	_, err := newMinter(cs, time.Hour, nil).Mint(context.Background(), 7, "pool-a-seven")
	if err == nil {
		t.Fatal("want an error")
	}
	sec := created(t, cs)[0].Data["token-secret"]
	if strings.Contains(err.Error(), string(sec)) || strings.Contains(err.Error(), "admission") {
		t.Fatalf("the API message leaked: %v", err)
	}
}

func TestMintErrorWithAnUnknownReasonIsGeneric(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cs.PrependReactor("create", "secrets",
		func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, &apierrors.StatusError{ErrStatus: metav1.Status{
				Status: metav1.StatusFailure, Reason: "SENTINEL-reason", Message: "SENTINEL-message"}}
		})
	_, err := newMinter(cs, time.Hour, nil).Mint(context.Background(), 7, "pool-a-seven")
	if err == nil || strings.Contains(err.Error(), "SENTINEL") ||
		!strings.Contains(err.Error(), "request failed") {
		t.Fatalf("want the generic category, got %v", err)
	}
}

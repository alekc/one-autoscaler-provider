package provider

import (
	"context"
	"encoding/base64"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"gopkg.in/yaml.v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/alekc/one-autoscaler-provider/internal/bootstrap"
	"github.com/alekc/one-autoscaler-provider/internal/one"
)

// failMinter fails every mint and counts the calls.
type failMinter struct{ calls int }

func (m *failMinter) Mint(context.Context, int, string) (bootstrap.Token, error) {
	m.calls++
	return bootstrap.Token{}, errors.New("api down")
}

var userDataRe = regexp.MustCompile(`USER_DATA="([^"]*)"`)

// decodedUserData returns the Talos config the VM's CONTEXT carries.
func decodedUserData(t *testing.T, e *env, id int) string {
	t.Helper()
	m := userDataRe.FindStringSubmatch(e.f.Contexts[id])
	if m == nil {
		t.Fatalf("no USER_DATA in %q", e.f.Contexts[id])
	}
	b, err := base64.StdEncoding.DecodeString(m[1])
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestMintedTokenReachesUserData(t *testing.T) {
	cs := fake.NewSimpleClientset()
	minter := bootstrap.New(cs.CoreV1().Secrets(bootstrap.Namespace), 20*time.Minute,
		[]string{"system:bootstrappers:nodes"}, nil, nil)
	e := newEnvCfg(t, func(c *Config, _ *one.Fake) { c.Tokens = minter })
	e.startWorker()
	if err := e.increase(1); err != nil {
		t.Fatal(err)
	}
	e.waitIdle()
	vms := e.f.All()
	if len(vms) != 1 {
		t.Fatalf("%d VMs, want 1", len(vms))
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
	if err := yaml.Unmarshal([]byte(decodedUserData(t, e, vms[0].ID)), &cfg); err != nil {
		t.Fatal(err)
	}
	if got := cfg.Machine.Kubelet.ExtraArgs["provider-id"]; got != instanceID(vms[0].ID) {
		t.Fatalf("provider-id = %q", got)
	}
	secs, err := cs.CoreV1().Secrets(bootstrap.Namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil || len(secs.Items) != 1 {
		t.Fatalf("secrets: %v %v", secs, err)
	}
	s := secs.Items[0]
	want := string(s.Data["token-id"]) + "." + string(s.Data["token-secret"])
	if cfg.Cluster.Token != want {
		t.Fatalf("cluster.token = %q, want the minted token", cfg.Cluster.Token)
	}
	if s.Annotations[bootstrap.VMAnnotation] != strings.TrimPrefix(instanceID(vms[0].ID), "one://") {
		t.Fatalf("annotation %v", s.Annotations)
	}
	if vm, _, ok := minter.Registry().Lookup(string(s.Data["token-id"])); !ok || vm != vms[0].Name {
		t.Fatalf("registry has %q %v for the token, want %q", vm, ok, vms[0].Name)
	}
	if got := testutil.ToFloat64(e.s.m.BootstrapMinted); got != 1 {
		t.Fatalf("minted counter = %v", got)
	}
}

func TestMintFailureTerminatesTheVM(t *testing.T) {
	fm := &failMinter{}
	e := newEnvCfg(t, func(c *Config, _ *one.Fake) { c.Tokens = fm })
	e.startWorker()
	if err := e.increase(1); err != nil {
		t.Fatal(err)
	}
	e.waitIdle()
	if fm.calls != 1 {
		t.Fatalf("%d mints, want 1", fm.calls)
	}
	if n := e.f.Count("update"); n != 0 {
		t.Fatalf("UpdateContext ran %d times after a failed mint", n)
	}
	if n := e.f.Count("release"); n != 0 {
		t.Fatalf("release ran %d times after a failed mint", n)
	}
	if n := e.f.Count("terminate"); n != 1 {
		t.Fatalf("terminate ran %d times, want 1", n)
	}
	if n := len(e.f.All()); n != 0 {
		t.Fatalf("%d VMs leaked", n)
	}
	ph := e.placeholders()
	if len(ph) != 1 || !strings.Contains(ph[0].Status.ErrorInfo.ErrorMessage, "mint bootstrap token") {
		t.Fatalf("placeholders = %v", ph)
	}
	if got := testutil.ToFloat64(e.s.m.BootstrapErrors); got != 1 {
		t.Fatalf("error counter = %v", got)
	}
	if got := testutil.ToFloat64(e.s.m.BootstrapMinted); got != 0 {
		t.Fatalf("minted counter = %v", got)
	}
}

func TestNoMinterLeavesClusterTokenAlone(t *testing.T) {
	e := newEnv(t)
	e.startWorker()
	if err := e.increase(1); err != nil {
		t.Fatal(err)
	}
	e.waitIdle()
	vms := e.f.All()
	if len(vms) != 1 {
		t.Fatalf("%d VMs, want 1", len(vms))
	}
	if strings.Contains(decodedUserData(t, e, vms[0].ID), "token:") {
		t.Fatal("a token appeared without a minter")
	}
	if got := testutil.ToFloat64(e.s.m.BootstrapMinted); got != 0 {
		t.Fatalf("minted counter = %v", got)
	}
}

func TestValidateTokensNeedsPatchableConfig(t *testing.T) {
	cfg := testConfig()
	cfg.Tokens = &failMinter{}
	cfg.WorkerConfig = []byte(workerCfg + "cluster: x\n")
	if err := cfg.Validate(); err == nil {
		t.Fatal("a non-mapping cluster must be refused when minting")
	}
	cfg.Tokens = nil
	if err := cfg.Validate(); err != nil {
		t.Fatalf("without minting the config is not patched with a token: %v", err)
	}
}

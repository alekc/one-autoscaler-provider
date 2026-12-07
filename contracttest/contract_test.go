// Package contracttest drives the provider through cluster-autoscaler's own
// externalgrpc client. It is a separate module so the provider module does
// not depend on cluster-autoscaler.
package contracttest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider"
	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider/externalgrpc"
	"k8s.io/autoscaler/cluster-autoscaler/config"
	coreoptions "k8s.io/autoscaler/cluster-autoscaler/core/options"
)

const (
	groupID = "pool-a"
	prefix  = "pool-a-"
)

type ready struct {
	Addr string         `json:"addr"`
	Seed map[string]int `json:"seed"`
}

// buildFake builds cmd/fake-one-server into a temporary directory.
func buildFake(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "fake-one-server")
	build := exec.Command("go", "build", "-o", bin, "./cmd/fake-one-server")
	build.Dir = ".."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build fake server: %v\n%s", err, out)
	}
	return bin
}

// startServer builds and starts cmd/fake-one-server with the given flags and
// returns its address.
func startServer(t *testing.T, args ...string) ready {
	t.Helper()
	bin := buildFake(t)
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, bin, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); _ = cmd.Wait() })

	lines := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			if strings.HasPrefix(sc.Text(), "READY ") {
				lines <- strings.TrimPrefix(sc.Text(), "READY ")
				return
			}
		}
		close(lines)
	}()
	select {
	case l, ok := <-lines:
		if !ok {
			t.Fatal("fake server exited before it was ready")
		}
		var r ready
		if err := json.Unmarshal([]byte(l), &r); err != nil {
			t.Fatal(err)
		}
		return r
	case <-time.After(30 * time.Second):
		t.Fatal("fake server not ready in 30s")
	}
	return ready{}
}

func newProvider(t *testing.T, addr string) cloudprovider.CloudProvider {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "cloud-config.yaml")
	body := fmt.Sprintf("address: %s\ngrpc_timeout: 5s\n", addr)
	if err := os.WriteFile(cfgPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	opts := &coreoptions.AutoscalerOptions{
		AutoscalingOptions: config.AutoscalingOptions{CloudConfig: cfgPath},
	}
	p := externalgrpc.BuildExternalGrpc(opts, cloudprovider.NodeGroupDiscoveryOptions{}, nil)
	t.Cleanup(func() { _ = p.Cleanup() })
	return p
}

func k8sNode(name, providerID string) *apiv1.Node {
	return &apiv1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       apiv1.NodeSpec{ProviderID: providerID},
	}
}

func providerID(id int) string { return fmt.Sprintf("one://%d", id) }

func group(t *testing.T, p cloudprovider.CloudProvider) cloudprovider.NodeGroup {
	t.Helper()
	gs := p.NodeGroups()
	if len(gs) != 1 {
		t.Fatalf("NodeGroups = %d, want 1", len(gs))
	}
	return gs[0]
}

func TestContract(t *testing.T) {
	srv := startServer(t)
	p := newProvider(t, srv.Addr)
	ng := group(t, p)

	t.Run("NodeGroups", func(t *testing.T) {
		if ng.Id() != groupID || ng.MinSize() != 0 || ng.MaxSize() != 5 {
			t.Fatalf("group = %s %d %d", ng.Id(), ng.MinSize(), ng.MaxSize())
		}
	})

	t.Run("NodeGroupForNode", func(t *testing.T) {
		for _, n := range []string{
			"worker-001", "worker-002", "worker-003", "worker-004",
			"control-plane-001", "control-plane-002",
		} {
			g, err := p.NodeGroupForNode(k8sNode(n, ""))
			if err != nil || g != nil {
				t.Errorf("%s: group %v err %v, want none", n, g, err)
			}
		}
		member := providerID(srv.Seed["member"])
		g, err := p.NodeGroupForNode(k8sNode(prefix+"seed01", member))
		if err != nil || g == nil || g.Id() != groupID {
			t.Errorf("member: %v %v", g, err)
		}
		for _, k := range []string{"foreign", "unprefixed"} {
			g, err := p.NodeGroupForNode(k8sNode("x", providerID(srv.Seed[k])))
			if err != nil || g != nil {
				t.Errorf("%s: %v %v, want none", k, g, err)
			}
		}
		g, err = p.NodeGroupForNode(k8sNode(member, member))
		if err != nil || g == nil {
			t.Errorf("fake node: %v %v", g, err)
		}
	})

	t.Run("IncreaseSize and Nodes", func(t *testing.T) {
		if err := ng.IncreaseSize(2); err != nil {
			t.Fatal(err)
		}
		if got, err := ng.TargetSize(); err != nil || got != 3 {
			t.Fatalf("target = %d, %v; want 3", got, err)
		}
		deadline := time.Now().Add(10 * time.Second)
		var insts []cloudprovider.Instance
		for {
			var err error
			insts, err = ng.Nodes()
			if err != nil {
				t.Fatal(err)
			}
			if len(insts) == 3 || time.Now().After(deadline) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if len(insts) != 3 {
			t.Fatalf("Nodes = %d, want 3", len(insts))
		}
		for _, in := range insts {
			if !strings.HasPrefix(in.Id, "one://") || in.Status == nil {
				t.Errorf("instance %+v", in)
			}
		}
		if err := ng.IncreaseSize(4); err == nil {
			t.Error("increase beyond max must fail")
		}
	})

	t.Run("Refresh", func(t *testing.T) {
		if err := p.Refresh(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("DeleteNodes", func(t *testing.T) {
		insts, err := ng.Nodes()
		if err != nil {
			t.Fatal(err)
		}
		var victim string
		for _, in := range insts {
			if in.Id != providerID(srv.Seed["member"]) {
				victim = in.Id
				break
			}
		}
		if victim == "" {
			t.Fatal("no created instance to delete")
		}
		if err := ng.DeleteNodes([]*apiv1.Node{k8sNode(victim, victim)}); err != nil {
			t.Fatal(err)
		}
		if err := ng.DeleteNodes([]*apiv1.Node{k8sNode(victim, victim)}); err != nil {
			t.Fatalf("second delete must succeed: %v", err)
		}
		if got, err := ng.TargetSize(); err != nil || got != 2 {
			t.Fatalf("target = %d, %v; want 2", got, err)
		}
		err = ng.DeleteNodes([]*apiv1.Node{k8sNode("x", providerID(srv.Seed["foreign"]))})
		if err == nil {
			t.Error("deleting a foreign VM must fail")
		}
		err = ng.DeleteNodes([]*apiv1.Node{k8sNode("worker-001", "")})
		if err == nil {
			t.Error("deleting a tofu node must fail")
		}
		if got, _ := ng.TargetSize(); got != 2 {
			t.Fatalf("refused deletes changed the target to %d", got)
		}
	})

	t.Run("DecreaseTargetSize never deletes", func(t *testing.T) {
		if err := ng.DecreaseTargetSize(-1); err == nil {
			t.Error("decrease with nothing queued must fail")
		}
		if got, _ := ng.TargetSize(); got != 2 {
			t.Fatalf("target = %d, want 2", got)
		}
	})

	t.Run("TemplateNodeInfo", func(t *testing.T) {
		info, err := ng.TemplateNodeInfo()
		if err != nil {
			t.Fatal(err)
		}
		n := info.Node()
		if n.Labels["example.com/pool"] != "pool-a" ||
			n.Labels["kubernetes.io/arch"] != "amd64" {
			t.Errorf("labels %v", n.Labels)
		}
		if len(n.Spec.Taints) != 1 || n.Spec.Taints[0].Effect != apiv1.TaintEffectNoSchedule {
			t.Errorf("taints %v", n.Spec.Taints)
		}
		cpu := n.Status.Allocatable[apiv1.ResourceCPU]
		if cpu.Value() != 4 {
			t.Errorf("cpu %v", cpu.String())
		}
	})

	t.Run("optional RPCs", func(t *testing.T) {
		if _, err := ng.GetOptions(config.NodeGroupAutoscalingOptions{}); !errors.Is(err, cloudprovider.ErrNotImplemented) {
			t.Errorf("GetOptions: %v", err)
		}
		if got := p.GPULabel(); got != "" {
			t.Errorf("GPULabel %q", got)
		}
		if got := p.GetAvailableGPUTypes(); len(got) != 0 {
			t.Errorf("GPU types %v", got)
		}
	})
}

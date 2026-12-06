package provider

import (
	"context"
	"testing"
	"time"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	pb "github.com/alekc/one-autoscaler-provider/proto"
)

func (e *env) instances() []*pb.Instance {
	e.t.Helper()
	r, err := e.s.NodeGroupNodes(context.Background(),
		&pb.NodeGroupNodesRequest{Id: testGroup})
	if err != nil {
		e.t.Fatal(err)
	}
	return r.Instances
}

func TestKeepOnHoldSkipsRelease(t *testing.T) {
	e := newEnvCfg(t, func(c *Config, _ *one.Fake) { c.KeepOnHold = true })
	e.startWorker()
	if err := e.increase(1); err != nil {
		t.Fatal(err)
	}
	e.waitIdle()
	if n := e.f.Count("update"); n != 1 {
		t.Fatalf("update called %d times, want 1", n)
	}
	if n := e.f.Count("release"); n != 0 {
		t.Fatalf("release called %d times, want 0", n)
	}
	vms := e.f.All()
	if len(vms) != 1 || vms[0].State != one.StateHold {
		t.Fatalf("want one VM on HOLD, got %+v", vms)
	}
	if e.f.Contexts[vms[0].ID] == "" {
		t.Fatal("CONTEXT was not written")
	}
	e.refresh()
	if got := e.target(); got != 1 {
		t.Fatalf("target = %d, want 1", got)
	}
	in := e.instances()
	if len(in) != 1 || in[0].Status.InstanceState != pb.InstanceStatus_instanceCreating ||
		in[0].Status.ErrorInfo != nil {
		t.Fatalf("fresh HOLD VM: %+v", in)
	}
	// Past the placement timeout it is a failed provision, as before.
	e.now = e.now.Add(6 * time.Minute)
	in = e.instances()
	if len(in) != 1 || in[0].Status.ErrorInfo.GetErrorCode() != "one-stuck-on-hold" {
		t.Fatalf("stuck HOLD VM: %+v", in)
	}
}

func TestReleaseIsTheDefault(t *testing.T) {
	e := newEnv(t)
	e.startWorker()
	if err := e.increase(1); err != nil {
		t.Fatal(err)
	}
	e.waitIdle()
	if n := e.f.Count("release"); n != 1 {
		t.Fatalf("release called %d times, want 1", n)
	}
	if vms := e.f.All(); len(vms) != 1 || vms[0].State == one.StateHold {
		t.Fatalf("want the VM released, got %+v", vms)
	}
}

package contracttest

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider"
)

// replicas drives cmd/fake-one-server in control mode: several provider
// servers over one fake OpenNebula, so a test can stop one and start another.
type replicas struct {
	t   *testing.T
	in  io.Writer
	out *bufio.Scanner
}

func startReplicas(t *testing.T, maxSize int) *replicas {
	t.Helper()
	cmd := exec.Command(buildFake(t), "-control", "-max-size", fmt.Sprint(maxSize))
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = in.Close(); _ = cmd.Wait() })
	return &replicas{t: t, in: in, out: bufio.NewScanner(out)}
}

// do sends one command and returns the payload of its one-line answer.
func (r *replicas) do(want, format string, a ...any) string {
	r.t.Helper()
	if _, err := fmt.Fprintf(r.in, format+"\n", a...); err != nil {
		r.t.Fatal(err)
	}
	if !r.out.Scan() {
		r.t.Fatalf("fake server closed after %q", fmt.Sprintf(format, a...))
	}
	tag, payload, _ := strings.Cut(r.out.Text(), " ")
	if tag != want {
		r.t.Fatalf("answer %q, want %s", r.out.Text(), want)
	}
	return payload
}

// start launches a provider server and returns its client and node group.
func (r *replicas) start(name string) (cloudprovider.CloudProvider, cloudprovider.NodeGroup) {
	r.t.Helper()
	var rd ready
	if err := json.Unmarshal([]byte(r.do("READY", "start %s", name)), &rd); err != nil {
		r.t.Fatal(err)
	}
	p := newProvider(r.t, rd.Addr)
	return p, group(r.t, p)
}

func (r *replicas) vms() int {
	r.t.Helper()
	var n int
	if _, err := fmt.Sscan(r.do("COUNT", "count"), &n); err != nil {
		r.t.Fatal(err)
	}
	return n
}

// waitNodes polls Nodes until ok accepts the list.
func waitNodes(t *testing.T, ng cloudprovider.NodeGroup, ok func([]cloudprovider.Instance) bool) []cloudprovider.Instance {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		insts, err := ng.Nodes()
		if err != nil {
			t.Fatal(err)
		}
		if ok(insts) {
			return insts
		}
		if time.Now().After(deadline) {
			t.Fatalf("Nodes did not settle, last: %+v", insts)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func onlyInstance(t *testing.T, ng cloudprovider.NodeGroup) cloudprovider.Instance {
	t.Helper()
	insts, err := ng.Nodes()
	if err != nil || len(insts) != 1 {
		t.Fatalf("Nodes = %+v, %v; want exactly one instance", insts, err)
	}
	return insts[0]
}

func targetIs(t *testing.T, ng cloudprovider.NodeGroup, want int) {
	t.Helper()
	if got, err := ng.TargetSize(); err != nil || got != want {
		t.Fatalf("target = %d, %v; want %d", got, err, want)
	}
}

// settle gives a new server's worker time to act on anything it thinks it
// owes, then checks it made no VM.
func settle(t *testing.T, r *replicas, vms int) {
	t.Helper()
	time.Sleep(time.Second)
	if got := r.vms(); got != vms {
		t.Fatalf("fake has %d VMs, want %d", got, vms)
	}
}

// TestRestartKeepsTheVM: a replacement server finds a finished VM in
// OpenNebula and counts it, without allocating another.
func TestRestartKeepsTheVM(t *testing.T) {
	r := startReplicas(t, 2)
	pa, a := r.start("a")
	if err := a.IncreaseSize(1); err != nil {
		t.Fatal(err)
	}
	// Refresh lists OpenNebula again, so the released VM shows as running.
	insts := waitNodes(t, a, func(l []cloudprovider.Instance) bool {
		if err := pa.Refresh(); err != nil {
			t.Fatal(err)
		}
		return len(l) == 1 && l[0].Status != nil &&
			l[0].Status.State == cloudprovider.InstanceRunning
	})
	r.do("OK", "stop a")

	_, b := r.start("b")
	targetIs(t, b, 1)
	if got := onlyInstance(t, b); got.Id != insts[0].Id {
		t.Fatalf("B lists %s, A created %s", got.Id, insts[0].Id)
	}
	settle(t, r, 1)
	targetIs(t, b, 1)
}

// TestRestartWithVMLeftOnHold: a server died between Allocate and
// UpdateContext, leaving a VM on HOLD. The replacement counts it, reports it
// as creating and then as stuck, and never makes a second one.
func TestRestartWithVMLeftOnHold(t *testing.T) {
	r := startReplicas(t, 2)
	// The harness cannot stop a server between two OpenNebula calls, so the
	// VM is created as the dead server would have left it.
	var id int
	if _, err := fmt.Sscan(r.do("VM", "hold 60"), &id); err != nil {
		t.Fatal(err)
	}
	pb, b := r.start("b")
	targetIs(t, b, 1)
	in := onlyInstance(t, b)
	if in.Id != providerID(id) || in.Status == nil ||
		in.Status.State != cloudprovider.InstanceCreating || in.Status.ErrorInfo != nil {
		t.Fatalf("young HOLD VM: %+v, want creating without error info", in)
	}

	r.do("OK", "age %d 400", id)
	if err := pb.Refresh(); err != nil {
		t.Fatal(err)
	}
	insts := waitNodes(t, b, func(l []cloudprovider.Instance) bool {
		return len(l) == 1 && l[0].Status != nil && l[0].Status.ErrorInfo != nil
	})
	if code := insts[0].Status.ErrorInfo.ErrorCode; code != "one-stuck-on-hold" {
		t.Fatalf("error code %q, want one-stuck-on-hold", code)
	}
	targetIs(t, b, 1)
	settle(t, r, 1)
	targetIs(t, b, 1)
}

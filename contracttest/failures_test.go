package contracttest

import (
	"strings"
	"testing"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider"
)

// failedInstance polls Nodes until a failed-provision instance is listed.
func failedInstance(t *testing.T, ng cloudprovider.NodeGroup) (cloudprovider.Instance, bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		insts, err := ng.Nodes()
		if err != nil {
			t.Fatal(err)
		}
		for _, in := range insts {
			if strings.HasPrefix(in.Id, "one://failed-") {
				return in, true
			}
		}
		if time.Now().After(deadline) {
			return cloudprovider.Instance{}, false
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestContractFailureHandling checks what cluster-autoscaler's own client
// makes of a member in UNKNOWN and of a failed provision.
func TestContractFailureHandling(t *testing.T) {
	srv := startServer(t, "-seed-unknown", "-fail-allocate")
	p := newProvider(t, srv.Addr)
	ng := group(t, p)

	t.Run("long-running UNKNOWN member has no ErrorInfo", func(t *testing.T) {
		insts, err := ng.Nodes()
		if err != nil {
			t.Fatal(err)
		}
		want := providerID(srv.Seed["unknown"])
		for _, in := range insts {
			if in.Id != want {
				continue
			}
			if in.Status == nil || in.Status.State != cloudprovider.InstanceRunning ||
				in.Status.ErrorInfo != nil {
				t.Fatalf("status %+v, want running without error info", in.Status)
			}
			return
		}
		t.Fatalf("%s not listed in %v", want, insts)
	})

	var placeholder string
	t.Run("failed provision is a creating instance with ErrorInfo", func(t *testing.T) {
		if err := ng.IncreaseSize(1); err != nil {
			t.Fatal(err)
		}
		in, ok := failedInstance(t, ng)
		if !ok {
			t.Fatal("no failed-provision instance listed")
		}
		placeholder = in.Id
		st := in.Status
		if st == nil || st.State != cloudprovider.InstanceCreating || st.ErrorInfo == nil ||
			st.ErrorInfo.ErrorClass != cloudprovider.OutOfResourcesErrorClass ||
			st.ErrorInfo.ErrorCode == "" {
			t.Fatalf("status %+v", st)
		}
		if got, err := ng.TargetSize(); err != nil || got != 3 {
			t.Fatalf("target = %d, %v; want 3 (two members and the failed one)", got, err)
		}
	})

	t.Run("DeleteNodes removes the failed provision", func(t *testing.T) {
		if placeholder == "" {
			t.Skip("no placeholder")
		}
		for i := 0; i < 2; i++ {
			err := ng.DeleteNodes([]*apiv1.Node{k8sNode(placeholder, placeholder)})
			if err != nil {
				t.Fatalf("delete #%d: %v", i, err)
			}
		}
		insts, err := ng.Nodes()
		if err != nil {
			t.Fatal(err)
		}
		for _, in := range insts {
			if in.Id == placeholder {
				t.Fatalf("%s still listed", placeholder)
			}
		}
		if got, err := ng.TargetSize(); err != nil || got != 2 {
			t.Fatalf("target = %d, %v; want 2", got, err)
		}
	})
}

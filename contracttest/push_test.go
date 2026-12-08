package contracttest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestContractConfigPush scales up with delivery by push and checks that the
// fake Talos maintenance server receives the config of the new VM.
func TestContractConfigPush(t *testing.T) {
	log := filepath.Join(t.TempDir(), "pushed.yaml")
	srv := startServer(t, "-talos-api", "-push-log", log)
	p := newProvider(t, srv.Addr)
	ng := group(t, p)

	if err := ng.IncreaseSize(1); err != nil {
		t.Fatal(err)
	}
	var created string
	deadline := time.Now().Add(15 * time.Second)
	for created == "" {
		insts, err := ng.Nodes()
		if err != nil {
			t.Fatal(err)
		}
		for _, in := range insts {
			if in.Id != providerID(srv.Seed["member"]) && in.Id != providerID(srv.Seed["foreign"]) &&
				in.Id != providerID(srv.Seed["unprefixed"]) && strings.HasPrefix(in.Id, "one://") &&
				!strings.HasPrefix(in.Id, "one://failed-") {
				created = in.Id
			}
		}
		if created == "" && time.Now().After(deadline) {
			t.Fatal("no VM was created")
		}
		time.Sleep(20 * time.Millisecond)
	}
	var data []byte
	for time.Now().Before(deadline) {
		// cluster-autoscaler refreshes every loop; that is what lists the VM
		// as running for the pusher.
		if err := p.Refresh(); err != nil {
			t.Fatal(err)
		}
		if b, err := os.ReadFile(log); err == nil && len(b) > 0 {
			data = b
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if data == nil {
		t.Fatal("no config reached the maintenance server")
	}
	if !strings.Contains(string(data), "provider-id: "+created) {
		t.Fatalf("pushed config lacks provider-id %s:\n%s", created, data)
	}
	insts, err := ng.Nodes()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, in := range insts {
		if in.Id != created {
			continue
		}
		found = true
		if in.Status == nil {
			t.Fatal("created VM has no status")
		}
		if in.Status.ErrorInfo != nil {
			t.Fatalf("created VM has error info: %+v", in.Status.ErrorInfo)
		}
	}
	if !found {
		t.Fatalf("created VM %s is missing from the final node list", created)
	}
}

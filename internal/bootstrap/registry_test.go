package bootstrap

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"
)

func TestMintRecordsTokenID(t *testing.T) {
	m := newMinter(fake.NewSimpleClientset(), 20*time.Minute, nil)
	tok, err := m.Mint(context.Background(), 4, "pool-a-four")
	if err != nil {
		t.Fatal(err)
	}
	if vm, ok := m.Registry().Lookup(tok.ID); !ok || vm != "pool-a-four" {
		t.Fatalf("lookup %s = %q %v", tok.ID, vm, ok)
	}
	if _, ok := m.Registry().Lookup("zzzzzz"); ok {
		t.Fatal("an id never minted is known")
	}
}

// A failed mint records nothing.
func TestFailedMintRecordsNothing(t *testing.T) {
	m := newMinter(clashing(10), time.Hour, nil)
	if _, err := m.Mint(context.Background(), 7, "pool-a-seven"); err == nil {
		t.Fatal("want an error")
	}
	if n := m.Registry().Len(); n != 0 {
		t.Fatalf("%d entries after a failed mint", n)
	}
}

// A re-mint for the same VM adds a second id; the first stays known until
// its own retention ends.
func TestReMintAddsSecondID(t *testing.T) {
	m := newMinter(fake.NewSimpleClientset(), 20*time.Minute, nil)
	a, err := m.Mint(context.Background(), 4, "pool-a-four")
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.Mint(context.Background(), 4, "pool-a-four")
	if err != nil {
		t.Fatal(err)
	}
	if a.ID == b.ID {
		t.Fatal("re-mint reused the id")
	}
	for _, id := range []string{a.ID, b.ID} {
		if vm, ok := m.Registry().Lookup(id); !ok || vm != "pool-a-four" {
			t.Fatalf("lookup %s = %q %v", id, vm, ok)
		}
	}
}

func TestRegistryExpiry(t *testing.T) {
	now := t0
	r := NewRegistry(func() time.Time { return now })
	exp := t0.Add(20 * time.Minute)
	r.Record("aaaaaa", "pool-a-one", exp)
	now = exp.Add(Retention)
	if _, ok := r.Lookup("aaaaaa"); !ok {
		t.Fatal("dropped at the end of its retention")
	}
	now = now.Add(time.Second)
	if _, ok := r.Lookup("aaaaaa"); ok {
		t.Fatal("known past its retention")
	}
	if r.Len() != 1 {
		t.Fatal("lookup must not prune")
	}
	r.Record("bbbbbb", "pool-a-two", now.Add(20*time.Minute))
	if r.Len() != 1 {
		t.Fatalf("record did not prune: %d entries", r.Len())
	}
	if vm, ok := r.Lookup("bbbbbb"); !ok || vm != "pool-a-two" {
		t.Fatal("new entry missing")
	}
}

func TestRegistryConcurrent(t *testing.T) {
	r := NewRegistry(nil)
	var wg sync.WaitGroup
	for _, id := range strings.Split("abcdefgh", "") {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				r.Record(id, "vm", time.Now().Add(time.Minute))
				r.Lookup(id)
			}
		}()
	}
	wg.Wait()
	if r.Len() != 8 {
		t.Fatalf("%d entries, want 8", r.Len())
	}
}

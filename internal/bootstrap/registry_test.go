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
	vm, minted, ok := m.Registry().Lookup(tok.ID)
	if !ok || vm != "pool-a-four" || !minted.Equal(t0) {
		t.Fatalf("lookup %s = %q %v %v", tok.ID, vm, minted, ok)
	}
	if _, _, ok := m.Registry().Lookup("zzzzzz"); ok {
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

// Ids that clashed with an existing Secret are not recorded: only the id
// returned resolves.
func TestMintAfterClashRecordsOnlyReturnedID(t *testing.T) {
	cs := clashing(2)
	m := newMinter(cs, time.Hour, nil)
	tok, err := m.Mint(context.Background(), 7, "pool-a-seven")
	if err != nil {
		t.Fatal(err)
	}
	if n := m.Registry().Len(); n != 1 {
		t.Fatalf("%d entries, want 1", n)
	}
	for _, s := range created(t, cs) {
		id := string(s.Data["token-id"])
		_, _, ok := m.Registry().Lookup(id)
		if ok != (id == tok.ID) {
			t.Fatalf("id %s resolves %v, returned id %s", id, ok, tok.ID)
		}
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
		if vm, _, ok := m.Registry().Lookup(id); !ok || vm != "pool-a-four" {
			t.Fatalf("lookup %s = %q %v", id, vm, ok)
		}
	}
}

func TestRegistryExpiry(t *testing.T) {
	now := t0
	r := NewRegistry(func() time.Time { return now })
	exp := t0.Add(20 * time.Minute)
	r.Record("aaaaaa", "pool-a-one", t0, exp)
	now = exp.Add(Retention)
	if _, _, ok := r.Lookup("aaaaaa"); !ok {
		t.Fatal("dropped at the end of its retention")
	}
	now = now.Add(time.Second)
	if _, _, ok := r.Lookup("aaaaaa"); ok {
		t.Fatal("known past its retention")
	}
	if r.Len() != 1 {
		t.Fatal("lookup must not prune")
	}
	r.Record("bbbbbb", "pool-a-two", now, now.Add(20*time.Minute))
	if r.Len() != 1 {
		t.Fatalf("record did not prune: %d entries", r.Len())
	}
	if vm, _, ok := r.Lookup("bbbbbb"); !ok || vm != "pool-a-two" {
		t.Fatal("new entry missing")
	}
}

// A reused id takes the new VM and mint time.
func TestRegistryReusedID(t *testing.T) {
	r := NewRegistry(func() time.Time { return t0 })
	r.Record("aaaaaa", "pool-a-one", t0, t0.Add(time.Minute))
	later := t0.Add(30 * time.Second)
	r.Record("aaaaaa", "pool-a-two", later, later.Add(time.Minute))
	if vm, minted, ok := r.Lookup("aaaaaa"); !ok || vm != "pool-a-two" || !minted.Equal(later) {
		t.Fatalf("lookup = %q %v %v", vm, minted, ok)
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
				now := time.Now()
				r.Record(id, "vm", now, now.Add(time.Minute))
				r.Lookup(id)
			}
		}()
	}
	wg.Wait()
	if r.Len() != 8 {
		t.Fatalf("%d entries, want 8", r.Len())
	}
}

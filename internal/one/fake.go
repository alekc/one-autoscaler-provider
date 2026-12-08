package one

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"sort"
	"sync"
	"time"
)

var nameRe = regexp.MustCompile(`(?m)^NAME\s*=\s*"([^"]*)"`)

// Fake is an in-memory Client for tests and the fake server.
type Fake struct {
	mu        sync.Mutex
	nextID    int
	uid       int
	vms       map[int]*VM
	Contexts  map[int]string
	Templates []string
	// AutoRun makes Release move a VM straight to RUNNING.
	AutoRun bool
	// Failures injects an error for an operation name once per entry:
	// "list", "allocate", "update", "release", "info", "terminate".
	Failures map[string]error
	// Leases is returned by UsedLeases.
	Leases int
	// Calls counts operations by name.
	Calls map[string]int
	// KeepOnTerminate makes TerminateHard succeed without removing the VM.
	KeepOnTerminate bool
	// DefaultIP, when valid, is the address of every VM Allocate creates.
	DefaultIP netip.Addr
	// Hook runs at the start of every operation, outside the lock. A
	// non-nil error aborts the operation. Set it before sharing the fake.
	Hook func(ctx context.Context, op string) error
}

func (f *Fake) hook(ctx context.Context, op string) error {
	if f.Hook == nil {
		return nil
	}
	return f.Hook(ctx, op)
}

// SetName renames a VM.
func (f *Fake) SetName(id int, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if v, ok := f.vms[id]; ok {
		v.Name = name
	}
}

// NewFake returns an empty fake owned by user uid, handing out ids from 100.
func NewFake(uid int) *Fake {
	return &Fake{
		nextID: 100, uid: uid, vms: map[int]*VM{},
		Contexts: map[int]string{}, Failures: map[string]error{},
		Calls: map[string]int{},
	}
}

// failLocked consumes an injected failure. Caller holds mu.
func (f *Fake) failLocked(op string) error {
	f.Calls[op]++
	if err, ok := f.Failures[op]; ok {
		delete(f.Failures, op)
		return err
	}
	return nil
}

// FailNext makes the next call of op return err.
func (f *Fake) FailNext(op string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Failures[op] = err
}

// Add inserts a VM directly and returns its id.
func (f *Fake) Add(uid int, name string, state, lcm int) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	f.vms[f.nextID] = &VM{
		ID: f.nextID, UID: uid, Name: name, State: state, LCMState: lcm,
		Created: time.Now(),
	}
	return f.nextID
}

// Set changes the state of a VM.
func (f *Fake) Set(id, state, lcm int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if v, ok := f.vms[id]; ok {
		v.State, v.LCMState = state, lcm
	}
}

// SetIPs replaces the NIC addresses of a VM.
func (f *Fake) SetIPs(id int, ips ...netip.Addr) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if v, ok := f.vms[id]; ok {
		v.IPs = append([]netip.Addr(nil), ips...)
	}
}

// SetStarted changes the time a VM began running on a host.
func (f *Fake) SetStarted(id int, t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if v, ok := f.vms[id]; ok {
		v.Started = t
	}
}

// SetCreated changes the creation time of a VM.
func (f *Fake) SetCreated(id int, t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if v, ok := f.vms[id]; ok {
		v.Created = t
	}
}

// Count returns how many calls of op were made.
func (f *Fake) Count(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.Calls[op]
}

// Has reports whether the VM exists.
func (f *Fake) Has(id int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.vms[id]
	return ok
}

// All returns a copy of every VM, ordered by id.
func (f *Fake) All() []VM {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sortedLocked(func(VM) bool { return true })
}

func (f *Fake) sortedLocked(keep func(VM) bool) []VM {
	out := make([]VM, 0, len(f.vms))
	for _, v := range f.vms {
		if keep(*v) {
			out = append(out, *v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (f *Fake) UserID(context.Context) (int, error) { return f.uid, nil }

func (f *Fake) Allocate(ctx context.Context, tpl string, hold bool) (int, error) {
	if err := f.hook(ctx, "allocate"); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.failLocked("allocate"); err != nil {
		return 0, err
	}
	m := nameRe.FindStringSubmatch(tpl)
	if m == nil {
		return 0, errors.New("fake: template has no NAME")
	}
	state := StatePending
	if hold {
		state = StateHold
	}
	f.nextID++
	f.vms[f.nextID] = &VM{
		ID: f.nextID, UID: f.uid, Name: m[1], State: state, Created: time.Now(),
	}
	if f.DefaultIP.IsValid() {
		f.vms[f.nextID].IPs = []netip.Addr{f.DefaultIP}
	}
	f.Templates = append(f.Templates, tpl)
	return f.nextID, nil
}

func (f *Fake) UpdateContext(ctx context.Context, id int, tpl string) error {
	if err := f.hook(ctx, "update"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.failLocked("update"); err != nil {
		return err
	}
	if _, ok := f.vms[id]; !ok {
		return ErrNotFound
	}
	f.Contexts[id] = tpl
	return nil
}

func (f *Fake) Release(ctx context.Context, id int) error {
	if err := f.hook(ctx, "release"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.failLocked("release"); err != nil {
		return err
	}
	v, ok := f.vms[id]
	if !ok {
		return ErrNotFound
	}
	v.State, v.LCMState = StatePending, 0
	if f.AutoRun {
		v.State, v.LCMState = StateActive, LCMRunning
		v.Started = time.Now()
	}
	return nil
}

func (f *Fake) Info(ctx context.Context, id int) (VM, error) {
	if err := f.hook(ctx, "info"); err != nil {
		return VM{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.failLocked("info"); err != nil {
		return VM{}, err
	}
	v, ok := f.vms[id]
	if !ok {
		return VM{}, ErrNotFound
	}
	return *v, nil
}

func (f *Fake) ListMine(ctx context.Context) ([]VM, error) {
	if err := f.hook(ctx, "list"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.failLocked("list"); err != nil {
		return nil, err
	}
	return f.sortedLocked(func(v VM) bool { return v.UID == f.uid }), nil
}

func (f *Fake) TerminateHard(ctx context.Context, id int) error {
	if err := f.hook(ctx, "terminate"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.failLocked("terminate"); err != nil {
		return err
	}
	if _, ok := f.vms[id]; !ok {
		return ErrNotFound
	}
	if f.KeepOnTerminate {
		return nil
	}
	delete(f.vms, id)
	delete(f.Contexts, id)
	return nil
}

func (f *Fake) UsedLeases(ctx context.Context, vnetID int) (int, error) {
	if err := f.hook(ctx, "leases"); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.failLocked("leases"); err != nil {
		return 0, fmt.Errorf("vnet %d: %w", vnetID, err)
	}
	return f.Leases, nil
}

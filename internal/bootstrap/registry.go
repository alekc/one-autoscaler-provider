package bootstrap

import (
	"sync"
	"time"
)

// Retention is how long a token id stays known after its token expires. A
// CSR is made while the token is valid and given up 10 minutes after that.
const Retention = time.Hour

// Registry maps the id of each token minted by this process to the name of
// its VM and the mint time. It is safe for concurrent use and lost on restart.
type Registry struct {
	mu      sync.Mutex
	now     func() time.Time
	entries map[string]entry
}

type entry struct {
	vm              string
	minted, expires time.Time
}

// NewRegistry returns an empty registry; now may be nil for the wall clock.
func NewRegistry(now func() time.Time) *Registry {
	if now == nil {
		now = time.Now
	}
	return &Registry{now: now, entries: map[string]entry{}}
}

func (r *Registry) gone(e entry, now time.Time) bool {
	return now.After(e.expires.Add(Retention))
}

// Record adds a token and drops every entry past its retention. A reused id
// replaces the older entry.
func (r *Registry) Record(id, vm string, minted, expires time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	for k, e := range r.entries {
		if r.gone(e, now) {
			delete(r.entries, k)
		}
	}
	r.entries[id] = entry{vm: vm, minted: minted, expires: expires}
}

// Lookup returns the VM name a token id was minted for and the mint time.
func (r *Registry) Lookup(id string) (vm string, minted time.Time, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[id]
	if !ok || r.gone(e, r.now()) {
		return "", time.Time{}, false
	}
	return e.vm, e.minted, true
}

// Len returns the number of entries held, expired or not.
func (r *Registry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.entries)
}

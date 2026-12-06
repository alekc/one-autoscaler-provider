package provider

import (
	"time"

	"github.com/alekc/one-autoscaler-provider/internal/one"
)

// Watch sets the VM ids whose absence is counted. Ids already watched keep
// their count; a new id starts at zero; others are dropped.
func (s *Server) Watch(ids []int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := make(map[int]int, len(ids))
	for _, id := range ids {
		next[id] = s.misses[id]
	}
	s.misses = next
}

// Misses returns, per watched id, the successful listings in a row that
// lacked the VM, with the number and time of the last successful listing.
// A zero seq means no listing has succeeded yet.
func (s *Server) Misses() (seq uint64, at time.Time, misses map[int]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	misses = make(map[int]int, len(s.misses))
	for id, n := range s.misses {
		misses[id] = n
	}
	return s.listSeq, s.refreshedAt, misses
}

// ResetMisses zeroes every count, for a caller that found the listing stale.
func (s *Server) ResetMisses() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resetMissesLocked()
}

func (s *Server) resetMissesLocked() {
	for id := range s.misses {
		s.misses[id] = 0
	}
}

// countMissesLocked updates the counts from one successful listing. Any VM
// of the user counts as present whatever its name, so does one created here
// and not listed yet; only an absent or DONE VM is a miss.
func (s *Server) countMissesLocked(vms []one.VM) {
	if len(s.misses) == 0 {
		return
	}
	present := make(map[int]bool, len(vms)+len(s.local))
	for _, v := range vms {
		if v.State != one.StateDone {
			present[v.ID] = true
		}
	}
	for id := range s.local {
		present[id] = true
	}
	for id := range s.misses {
		if present[id] {
			s.misses[id] = 0
		} else {
			s.misses[id]++
		}
	}
}

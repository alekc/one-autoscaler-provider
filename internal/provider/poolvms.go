package provider

import (
	"slices"
	"sort"

	"github.com/alekc/one-autoscaler-provider/internal/one"
)

// PoolVMsByName returns the members of the last successful listing named
// name, ordered by id. It never calls OpenNebula. fresh is false when no
// listing has succeeded yet or the last one is older than StaleBound. A VM
// this server sent terminate-hard is returned with State DONE.
func (s *Server) PoolVMsByName(name string) (vms []one.VM, fresh bool) {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	fresh = s.listSeq > 0 && !s.refreshedAt.IsZero() &&
		now.Sub(s.refreshedAt) <= s.cfg.StaleBound
	// Only the snapshot: a VM created here and not listed yet has no NICs.
	for _, v := range s.snapshot {
		if v.Name != name {
			continue
		}
		v.IPs = slices.Clone(v.IPs)
		// Its addresses may be leased again before the next listing. Any age
		// counts: a refresh prunes the mark, deletingBound may be < StaleBound.
		if _, gone := s.deleting[v.ID]; gone {
			v.State, v.LCMState = one.StateDone, 0
		}
		vms = append(vms, v)
	}
	sort.Slice(vms, func(i, j int) bool { return vms[i].ID < vms[j].ID })
	return vms, fresh
}

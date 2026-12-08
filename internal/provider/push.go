package provider

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"time"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	"github.com/alekc/one-autoscaler-provider/internal/talosapi"
	"github.com/alekc/one-autoscaler-provider/internal/userdata"
)

const (
	probeTimeout = 5 * time.Second
	applyTimeout = 10 * time.Second
	// tokenRefresh is the remaining lifetime under which a cached bootstrap
	// token is minted again before a push.
	tokenRefresh = 5 * time.Minute
)

// Results of one push attempt, the label of the pushes counter.
const (
	pushOK         = "ok"
	pushNotReady   = "not_ready"
	pushConfigured = "configured"
	pushError      = "error"
	pushTimedOut   = "timeout"
)

// pushVM is what this process knows about the config push of one VM.
type pushVM struct {
	// done: the config was pushed, the node already has one, or it joined.
	done       bool
	classified bool // the first probe was logged
	token      string
	tokenExp   time.Time
}

// firstIPv4 returns the first IPv4 address of a VM.
func firstIPv4(v one.VM) (netip.Addr, bool) {
	for _, a := range v.IPs {
		if a.Is4() {
			return a, true
		}
	}
	return netip.Addr{}, false
}

// RunPusher pushes the worker config to new VMs every interval until ctx is
// done. It holds neither mu nor refreshSem while it talks to the network.
func (s *Server) RunPusher(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.pushOnce(ctx)
		}
	}
}

// pushCandidates copies the running members that may still need a config,
// pruning the push state of VMs that left the snapshot.
func (s *Server) pushCandidates() (cands []one.VM, busy bool) {
	now := s.now()
	s.mu.Lock()
	members := s.membersLocked()
	var out []one.VM
	live := make(map[int]bool, len(members))
	for _, v := range members {
		live[v.ID] = true
		if !s.liveLocked(v, now) || v.State != one.StateActive || v.LCMState != one.LCMRunning {
			continue
		}
		if _, ok := firstIPv4(v); ok {
			out = append(out, v)
		}
	}
	busy = s.busy > 0
	s.mu.Unlock()

	s.pushMu.Lock()
	for id := range s.pushes {
		if !live[id] {
			delete(s.pushes, id)
			delete(s.pushing, id)
		}
	}
	kept := out[:0]
	for _, v := range out {
		if st := s.pushes[v.ID]; st == nil || !st.done {
			kept = append(kept, v)
		}
	}
	s.pushMu.Unlock()
	sort.Slice(kept, func(i, j int) bool { return kept[i].ID < kept[j].ID })
	return kept, busy
}

// setPending sets the gauge to the candidates that are still not done.
func (s *Server) setPending(cands []one.VM) {
	s.pushMu.Lock()
	n := 0
	for _, v := range cands {
		if st := s.pushes[v.ID]; st == nil || !st.done {
			n++
		}
	}
	s.pushMu.Unlock()
	s.m.ConfigPushPending.Set(float64(n))
}

// pushOnce handles every candidate once. It stops at a failed Node list:
// without one nothing is pushed or terminated.
func (s *Server) pushOnce(ctx context.Context) {
	cands, busy := s.pushCandidates()
	defer s.setPending(cands)
	// The busy count is global: an allocation in progress pauses every push.
	if busy {
		return
	}
	for _, c := range cands {
		if ctx.Err() != nil || !s.pushOne(ctx, c) {
			return
		}
	}
}

func (s *Server) pushState(id int) *pushVM {
	s.pushMu.Lock()
	defer s.pushMu.Unlock()
	st := s.pushes[id]
	if st == nil {
		st = &pushVM{}
		s.pushes[id] = st
	}
	return st
}

func (s *Server) setPushing(id int, on bool) {
	s.pushMu.Lock()
	defer s.pushMu.Unlock()
	if on {
		s.pushing[id] = true
	} else {
		delete(s.pushing, id)
	}
}

func (s *Server) markPushDone(id int) {
	st := s.pushState(id)
	s.pushMu.Lock()
	st.done = true
	st.token = ""
	s.pushMu.Unlock()
}

// liveVM re-reads a candidate: it must still be a running member with the
// same address and not on its way out. ok is false for a skip.
func (s *Server) liveVM(ctx context.Context, id int, ip netip.Addr) (one.VM, bool) {
	cctx, cancel := context.WithTimeout(ctx, s.cfg.CallTimeout)
	defer cancel()
	v, err := s.one.Info(cctx, id)
	if err != nil {
		if !errors.Is(err, one.ErrNotFound) {
			s.log.Warn("config push: info failed", "id", id, "err", err)
		}
		return one.VM{}, false
	}
	if v.State != one.StateActive || v.LCMState != one.LCMRunning ||
		v.Terminating() || !s.isMemberVM(v) {
		return one.VM{}, false
	}
	if cur, ok := firstIPv4(v); !ok || cur != ip {
		s.log.Info("config push: address changed, skipping", "id", id)
		return one.VM{}, false
	}
	s.mu.Lock()
	sent := s.deletingLocked(id, s.now())
	s.mu.Unlock()
	return v, !sent
}

// pushOne runs the push steps for one candidate. It returns false when the
// tick must stop because the Node list failed.
func (s *Server) pushOne(ctx context.Context, c one.VM) bool {
	ip, _ := firstIPv4(c)
	v, ok := s.liveVM(ctx, c.ID, ip)
	if !ok {
		return true
	}
	joined, err := s.hasNode(ctx, v.ID)
	if err != nil {
		s.log.Warn("config push: node list failed, nothing done this tick", "err", err)
		return false
	}
	if joined {
		s.markPushDone(v.ID)
		return true
	}
	s.setPushing(v.ID, true)
	class, perr := s.probe(ctx, v, ip)
	s.setPushing(v.ID, false)

	timedOut := !v.Started.IsZero() && s.now().Sub(v.Started) > s.cfg.PushTimeout
	switch {
	case class == talosapi.Configured:
		s.m.ConfigPushes.WithLabelValues(pushConfigured).Inc()
		s.markPushDone(v.ID)
	case timedOut:
		return s.pushTimeout(ctx, v, ip)
	case class == talosapi.NotReady:
		s.m.ConfigPushes.WithLabelValues(pushNotReady).Inc()
	case class == talosapi.Failed:
		s.m.ConfigPushes.WithLabelValues(pushError).Inc()
		s.log.Warn("config push: probe failed", "id", v.ID, "err", perr)
	default:
		s.setPushing(v.ID, true)
		s.pushConfig(ctx, v, ip)
		s.setPushing(v.ID, false)
	}
	return true
}

func (s *Server) hasNode(ctx context.Context, id int) (bool, error) {
	cctx, cancel := context.WithTimeout(ctx, s.cfg.CallTimeout)
	defer cancel()
	ids, err := s.cfg.Nodes.ProviderIDs(cctx)
	if err != nil {
		return false, err
	}
	return ids[id], nil
}

// probe classifies the VM's apid and logs the first answer once per VM.
func (s *Server) probe(ctx context.Context, v one.VM, ip netip.Addr) (talosapi.Class, error) {
	pctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	class, err := s.cfg.Maintenance.Probe(pctx, ip)
	st := s.pushState(v.ID)
	s.pushMu.Lock()
	first := !st.classified
	st.classified = true
	s.pushMu.Unlock()
	if first {
		s.log.Info("worker config probe", "id", v.ID, "name", v.Name,
			"ip", ip.String(), "class", class.String())
	}
	return class, err
}

// token returns the VM's bootstrap token, minted on first use and again when
// under tokenRefresh is left. It is empty when minting is off.
func (s *Server) token(ctx context.Context, id int) (string, error) {
	if s.cfg.Tokens == nil {
		return "", nil
	}
	st := s.pushState(id)
	s.pushMu.Lock()
	tok, exp := st.token, st.tokenExp
	s.pushMu.Unlock()
	if tok != "" && exp.Sub(s.now()) >= tokenRefresh {
		return tok, nil
	}
	cctx, cancel := context.WithTimeout(ctx, s.cfg.CallTimeout)
	defer cancel()
	t, err := s.cfg.Tokens.Mint(cctx, id)
	if err != nil {
		s.m.BootstrapErrors.Inc()
		return "", fmt.Errorf("mint bootstrap token: %w", err)
	}
	s.m.BootstrapMinted.Inc()
	s.pushMu.Lock()
	st.token, st.tokenExp = t.Value(), t.Expires
	s.pushMu.Unlock()
	return t.Value(), nil
}

// pushConfig sends the patched config to a node that answered in
// maintenance mode. Neither the config nor the token is logged.
func (s *Server) pushConfig(ctx context.Context, v one.VM, ip netip.Addr) {
	fail := func(err error) {
		s.m.ConfigPushes.WithLabelValues(pushError).Inc()
		s.log.Warn("config push failed", "id", v.ID, "name", v.Name, "err", err)
	}
	tok, err := s.token(ctx, v.ID)
	if err != nil {
		fail(err)
		return
	}
	raw, err := userdata.PatchRaw(s.cfg.WorkerConfig, instanceID(v.ID), tok)
	if err != nil {
		fail(err)
		return
	}
	actx, cancel := context.WithTimeout(ctx, applyTimeout)
	defer cancel()
	if err := s.cfg.Maintenance.Apply(actx, ip, raw); err != nil {
		fail(err)
		return
	}
	s.m.ConfigPushes.WithLabelValues(pushOK).Inc()
	s.markPushDone(v.ID)
	s.log.Info("worker config pushed", "id", v.ID, "name", v.Name, "ip", ip.String())
}

// pushTimeout terminates a VM whose config never went out in time. It runs
// under mutMu, re-reads the VM and the Nodes, and records a placeholder only
// when the terminate succeeded. It returns false when the Node list failed.
func (s *Server) pushTimeout(ctx context.Context, c one.VM, ip netip.Addr) bool {
	s.mutMu.Lock()
	defer s.mutMu.Unlock()
	v, ok := s.liveVM(ctx, c.ID, ip)
	if !ok {
		return true
	}
	s.pushMu.Lock()
	inflight := s.pushing[v.ID]
	s.pushMu.Unlock()
	if inflight {
		return true
	}
	joined, err := s.hasNode(ctx, v.ID)
	if err != nil {
		s.log.Warn("config push: node list failed, nothing done this tick", "err", err)
		return false
	}
	if joined {
		s.markPushDone(v.ID)
		return true
	}
	if err := s.terminateCall(ctx, v.ID); err != nil {
		s.log.Error("config push timed out and terminate failed", "id", v.ID,
			"name", v.Name, "err", err)
		return true
	}
	s.mu.Lock()
	s.markDeletedLocked(v.ID)
	s.addPlaceholderLocked(errClassOther, "one-config-push-failed", fmt.Errorf(
		"no worker config reached vm %d within %s of its start", v.ID, s.cfg.PushTimeout))
	s.gaugesLocked()
	s.mu.Unlock()
	s.pushMu.Lock()
	delete(s.pushes, v.ID)
	s.pushMu.Unlock()
	s.m.ConfigPushes.WithLabelValues(pushTimedOut).Inc()
	s.log.Info("worker config push timed out, vm terminated", "id", v.ID, "name", v.Name)
	return true
}

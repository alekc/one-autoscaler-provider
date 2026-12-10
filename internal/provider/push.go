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
	// tokenRefresh is the most remaining lifetime under which a cached
	// bootstrap token is minted again; a short TTL uses half of it instead.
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
	// settled: the config was pushed or the node already has one, so it is
	// neither probed nor pushed to again. It may still miss its join.
	settled bool
	// joined: the VM has a Node; nothing more to do for it.
	joined     bool
	classified bool // the first probe was logged
	// The one-time warnings: no IPv4, no start time, too old to act on.
	warnedNoIP, warnedNoStart, warnedOld bool
	token                                string
	tokenExp                             time.Time
	tokenMargin                          time.Duration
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

// startOf is when the VM began running, or its creation time when
// OpenNebula recorded no start. It drives the push and join deadlines.
func startOf(v one.VM) time.Time {
	if v.Started.IsZero() {
		return v.Created
	}
	return v.Started
}

// tooOld reports a VM created longer ago than the provision error window,
// or one with no creation time to judge by. The deadline uses the start,
// this uses the creation: a VM migrated recently is still an old VM.
func (s *Server) tooOld(v one.VM) bool {
	c := v.Created
	if c.IsZero() {
		c = v.Started
	}
	return c.IsZero() || s.now().Sub(c) > s.cfg.ProvisionErrorWindow
}

// RunPusher pushes the worker config to new VMs every interval until ctx is
// done. It holds no lock while it probes or pushes.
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
// oldest first, pruning the state of VMs that left the snapshot.
func (s *Server) pushCandidates() (cands []one.VM, busy bool) {
	now := s.now()
	s.mu.Lock()
	members := s.membersLocked()
	var out []one.VM
	live := make(map[int]bool, len(members))
	for _, v := range members {
		live[v.ID] = true
		if s.liveLocked(v, now) && v.State == one.StateActive && v.LCMState == one.LCMRunning {
			out = append(out, v)
		}
	}
	for id := range s.expired {
		if !live[id] {
			delete(s.expired, id)
		}
	}
	busy = s.busy > 0
	s.mu.Unlock()

	s.pushMu.Lock()
	for id := range s.pushes {
		if !live[id] {
			delete(s.pushes, id)
		}
	}
	kept := out[:0]
	for _, v := range out {
		if st := s.pushes[v.ID]; st == nil || !st.joined {
			kept = append(kept, v)
		}
	}
	s.pushMu.Unlock()
	sort.SliceStable(kept, func(i, j int) bool {
		a, b := startOf(kept[i]), startOf(kept[j])
		if !a.Equal(b) {
			return a.Before(b)
		}
		return kept[i].ID < kept[j].ID
	})
	return kept, busy
}

// setPending sets the gauge to the candidates still waiting for their
// config. VMs already sent a terminate and VMs too old to act on are left
// out.
func (s *Server) setPending(cands []one.VM) {
	s.pushMu.Lock()
	var open []one.VM
	for _, v := range cands {
		if st := s.pushes[v.ID]; st == nil || (!st.settled && !st.joined) {
			open = append(open, v)
		}
	}
	s.pushMu.Unlock()
	now := s.now()
	s.mu.Lock()
	n := 0
	for _, v := range open {
		if !s.deletingLocked(v.ID, now) && !s.stoodForLocked(v.ID) && !s.tooOld(v) {
			n++
		}
	}
	s.mu.Unlock()
	s.m.ConfigPushPending.Set(float64(n))
}

// pushOnce handles every candidate once. It lists the Nodes once to filter
// the candidates and stops when that list fails: without it nothing is
// pushed or terminated.
func (s *Server) pushOnce(ctx context.Context) {
	cands, busy := s.pushCandidates()
	defer func() { s.setPending(cands) }()
	// The busy count is sampled here and again under the lock before a
	// terminate; a job that starts in between is not seen by the pushes.
	if busy || len(cands) == 0 {
		return
	}
	ids, err := s.nodeIDs(ctx)
	if err != nil {
		s.log.Warn("config push: node list failed, nothing done this tick", "err", err)
		return
	}
	for _, c := range cands {
		if ctx.Err() != nil {
			return
		}
		if ids[c.ID] {
			s.markJoined(c.ID)
			continue
		}
		if !s.pushOne(ctx, c) {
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

func (s *Server) markSettled(id int) {
	st := s.pushState(id)
	s.pushMu.Lock()
	st.settled = true
	st.token = ""
	s.pushMu.Unlock()
}

func (s *Server) markJoined(id int) {
	st := s.pushState(id)
	s.pushMu.Lock()
	st.joined, st.settled = true, true
	st.token = ""
	s.pushMu.Unlock()
}

// once reports true the first time it is called for a VM and flag.
func (s *Server) once(id int, flag func(*pushVM) *bool) bool {
	st := s.pushState(id)
	s.pushMu.Lock()
	defer s.pushMu.Unlock()
	f := flag(st)
	if *f {
		return false
	}
	*f = true
	return true
}

func (s *Server) nodeIDs(ctx context.Context) (map[int]bool, error) {
	cctx, cancel := context.WithTimeout(ctx, s.cfg.CallTimeout)
	defer cancel()
	return s.cfg.Nodes.ProviderIDs(cctx)
}

// hasNode reads the Nodes now, for the checks right before a side effect.
func (s *Server) hasNode(ctx context.Context, id int) (bool, error) {
	ids, err := s.nodeIDs(ctx)
	if err != nil {
		return false, err
	}
	return ids[id], nil
}

// memberLocked reports whether id is in the group's current view.
func (s *Server) memberLocked(id int) bool {
	if _, ok := s.snapshot[id]; ok {
		return true
	}
	_, ok := s.local[id]
	return ok
}

// liveVM re-reads a VM: it must still be a running member that was not sent
// terminate-hard and, when want is valid, still have that first IPv4. ok is
// false for a skip.
func (s *Server) liveVM(ctx context.Context, id int, want netip.Addr) (one.VM, bool) {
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
	if want.IsValid() {
		if cur, ok := firstIPv4(v); !ok || cur != want {
			s.log.Info("config push: address changed, skipping", "id", id)
			return one.VM{}, false
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return v, s.memberLocked(id) && !s.deletingLocked(id, s.now())
}

// pastStart reports a VM that began running longer ago than d. A VM with
// neither a start nor a creation time never counts, so it is not
// terminated on a guess.
func (s *Server) pastStart(v one.VM, d time.Duration) bool {
	b := startOf(v)
	return !b.IsZero() && s.now().Sub(b) > d
}

// pushOne runs the push steps for one candidate. It returns false when the
// tick must stop because the Node list failed.
func (s *Server) pushOne(ctx context.Context, c one.VM) bool {
	v, ok := s.liveVM(ctx, c.ID, netip.Addr{})
	if !ok {
		return true
	}
	s.mu.Lock()
	_, again := s.expired[v.ID]
	s.mu.Unlock()
	if again {
		// Terminated by this process, yet still listed: ask again.
		return s.expire(ctx, v, false, true)
	}
	if s.tooOld(v) {
		// Not probed, pushed or terminated; the Node list still watches it.
		if s.once(v.ID, func(p *pushVM) *bool { return &p.warnedOld }) {
			s.log.Warn("config push: VM without a Node is older than the provision "+
				"error window, leaving it alone", "id", v.ID, "name", v.Name)
		}
		return true
	}
	if v.Started.IsZero() && s.once(v.ID, func(p *pushVM) *bool { return &p.warnedNoStart }) {
		s.log.Warn("config push: no start time in the VM history, using its creation time",
			"id", v.ID, "name", v.Name)
	}
	st := s.pushState(v.ID)
	s.pushMu.Lock()
	settled := st.settled
	s.pushMu.Unlock()
	if settled {
		// Pushed or configured: only a missing join can still end it.
		if s.pastStart(v, s.cfg.PushTimeout+joinMargin) {
			return s.expire(ctx, v, true, false)
		}
		return true
	}
	ip, hasIP := firstIPv4(v)
	if !hasIP {
		if s.once(v.ID, func(p *pushVM) *bool { return &p.warnedNoIP }) {
			s.log.Warn("config push: running VM has no IPv4 address",
				"id", v.ID, "name", v.Name)
		}
		if s.pastStart(v, s.cfg.PushTimeout) {
			return s.expire(ctx, v, false, false)
		}
		return true
	}
	class, perr := s.probe(ctx, v, ip)
	if ctx.Err() != nil {
		return false
	}
	switch {
	case class == talosapi.Configured:
		// The VM may have moved or restarted during the probe: settle only
		// one that is still the same, else stay eligible for the next tick.
		if cur, ok := s.liveVM(ctx, v.ID, ip); !ok || !cur.Started.Equal(v.Started) {
			return true
		}
		s.m.ConfigPushes.WithLabelValues(pushConfigured).Inc()
		s.markSettled(v.ID)
	case s.pastStart(v, s.cfg.PushTimeout):
		return s.expire(ctx, v, false, false)
	case class == talosapi.NotReady:
		s.m.ConfigPushes.WithLabelValues(pushNotReady).Inc()
	case class == talosapi.Failed:
		s.m.ConfigPushes.WithLabelValues(pushError).Inc()
		s.log.Warn("config push: probe failed", "id", v.ID, "err", perr)
	default:
		s.pushConfig(ctx, v, ip)
	}
	return true
}

// probe classifies the VM's apid and logs the first answer once per VM.
func (s *Server) probe(ctx context.Context, v one.VM, ip netip.Addr) (talosapi.Class, error) {
	pctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	class, err := s.cfg.Maintenance.Probe(pctx, ip)
	if s.once(v.ID, func(p *pushVM) *bool { return &p.classified }) {
		s.log.Info("worker config probe", "id", v.ID, "name", v.Name,
			"ip", ip.String(), "class", class.String())
	}
	return class, err
}

// pushTokenNeed is the life a token must have left to be pushed: two reads
// of up to the call timeout, then the apply.
func pushTokenNeed(call time.Duration) time.Duration { return 2*call + applyTimeout }

// MinPushTokenTTL is the shortest bootstrap token TTL that works with the
// push: a fresh token is then reused for at least one more attempt.
func MinPushTokenTTL(call time.Duration) time.Duration { return 2 * pushTokenNeed(call) }

// token returns the VM's bootstrap token, minted on first use and again when
// less than the refresh margin is left. It is empty when minting is off.
func (s *Server) token(ctx context.Context, id int, name string) (string, error) {
	if s.cfg.Tokens == nil {
		return "", nil
	}
	st := s.pushState(id)
	s.pushMu.Lock()
	tok, exp, margin := st.token, st.tokenExp, st.tokenMargin
	s.pushMu.Unlock()
	// It must also outlive the pre-apply reads and the apply itself.
	need := max(margin, pushTokenNeed(s.cfg.CallTimeout))
	if tok != "" && exp.Sub(s.now()) >= need {
		return tok, nil
	}
	cctx, cancel := context.WithTimeout(ctx, s.cfg.CallTimeout)
	defer cancel()
	t, err := s.cfg.Tokens.Mint(cctx, id, name)
	if err != nil {
		s.m.BootstrapErrors.Inc()
		return "", fmt.Errorf("mint bootstrap token: %w", err)
	}
	s.m.BootstrapMinted.Inc()
	s.pushMu.Lock()
	st.token, st.tokenExp = t.Value(), t.Expires
	st.tokenMargin = min(tokenRefresh, t.Expires.Sub(s.now())/2)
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
	tok, err := s.token(ctx, v.ID, v.Name)
	if err != nil {
		fail(err)
		return
	}
	raw, err := userdata.PatchRaw(s.cfg.WorkerConfig, instanceID(v.ID), tok)
	if err != nil {
		fail(err)
		return
	}
	// The VM may have been deleted, replaced or joined since the probe. The
	// window is narrowed, not closed: a delete after this check reaches at
	// most a VM going away.
	if !s.stillPushable(ctx, v, ip) {
		return
	}
	actx, cancel := context.WithTimeout(ctx, applyTimeout)
	defer cancel()
	if err := s.cfg.Maintenance.Apply(actx, ip, raw); err != nil {
		fail(err)
		return
	}
	s.m.ConfigPushes.WithLabelValues(pushOK).Inc()
	s.markSettled(v.ID)
	s.log.Info("worker config pushed", "id", v.ID, "name", v.Name, "ip", ip.String())
}

// stillPushable re-checks the Nodes, then the VM, just before a push. The
// VM check is last so it is the freshest.
func (s *Server) stillPushable(ctx context.Context, v one.VM, ip netip.Addr) bool {
	joined, err := s.hasNode(ctx, v.ID)
	if err != nil {
		s.log.Warn("config push: node list failed, not pushing", "err", err)
		return false
	}
	if joined {
		s.markJoined(v.ID)
		return false
	}
	_, ok := s.liveVM(ctx, v.ID, ip)
	return ok
}

// expire terminates a VM that got no config, or got one and never joined
// (settled), if created inside the provision error window. A retry (already
// terminated here) skips that limit and adds no placeholder. A wait for
// mutMu over lockWait drops the verdict. False: the Node list failed.
func (s *Server) expire(ctx context.Context, c one.VM, settled, retry bool) bool {
	deadline := s.cfg.PushTimeout
	if settled {
		deadline += joinMargin
	}
	seen, seenOK := firstIPv4(c)
	v, ok := s.liveVM(ctx, c.ID, netip.Addr{})
	if !ok {
		return true
	}
	if cur, curOK := firstIPv4(v); curOK != seenOK || cur != seen {
		s.log.Info("config push: address changed, deciding again next tick", "id", v.ID)
		return true
	}
	if !retry && (s.tooOld(v) || !s.pastStart(v, deadline)) {
		return true
	}
	joined, err := s.hasNode(ctx, v.ID)
	if err != nil {
		s.log.Warn("config push: node list failed, nothing done this tick", "err", err)
		return false
	}
	if joined {
		s.markJoined(v.ID)
		return true
	}

	if s.beforeMut != nil {
		s.beforeMut()
	}
	waited := time.Now()
	s.mutMu.Lock()
	defer s.mutMu.Unlock()
	if time.Since(waited) > s.lockWait {
		s.log.Info("config push: waited too long for the lock, deciding again next tick",
			"id", v.ID)
		return true
	}
	s.mu.Lock()
	ok = s.memberLocked(v.ID) && !s.deletingLocked(v.ID, s.now()) && s.busy == 0 &&
		(retry || (!s.tooOld(v) && s.pastStart(v, deadline)))
	s.mu.Unlock()
	if !ok {
		return true
	}
	if err := s.terminateCall(ctx, v.ID); err != nil {
		s.log.Error("config push timed out and terminate failed", "id", v.ID,
			"name", v.Name, "err", err)
		return true
	}
	s.mu.Lock()
	s.markDeletedLocked(v.ID)
	_, again := s.expired[v.ID]
	first := !again
	if first {
		cause := fmt.Errorf("no worker config reached vm %d within %s of its start",
			v.ID, s.cfg.PushTimeout)
		if settled {
			cause = fmt.Errorf("vm %d did not join within %s of its start", v.ID, deadline)
		}
		s.addPlaceholderLocked(errClassOther, "one-config-push-failed", cause)
		s.expired[v.ID] = s.failed[len(s.failed)-1].id
	}
	s.gaugesLocked()
	s.mu.Unlock()
	if first {
		s.m.ConfigPushes.WithLabelValues(pushTimedOut).Inc()
		s.log.Info("worker config push timed out, vm terminated", "id", v.ID, "name", v.Name)
	} else {
		s.log.Info("vm still listed after its timeout terminate, terminated again",
			"id", v.ID, "name", v.Name)
	}
	return true
}

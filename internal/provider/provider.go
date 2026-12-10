package provider

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	"github.com/alekc/one-autoscaler-provider/internal/userdata"
	pb "github.com/alekc/one-autoscaler-provider/proto"
)

const providerScheme = "one://"

// localGrace is how long a VM created here is kept without being listed.
const localGrace = 5 * time.Minute

// deletingBound is how long a terminate-hard is trusted to take effect. A
// VM still listed after it is deletable again.
const deletingBound = 10 * time.Minute

// placeholderTTL is the safety net for a failed provision that
// cluster-autoscaler never deletes or cancels.
const placeholderTTL = 30 * time.Minute

// placeholderPrefix starts the id of a failed provision, which has no VM.
const placeholderPrefix = providerScheme + "failed-"

// placeholder stands for a requested VM that could not be provisioned. It
// counts in the target and is listed with error info, so cluster-autoscaler
// backs the group off instead of asking again at once.
type placeholder struct {
	id      string
	created time.Time
	class   int32
	code    string
	msg     string
}

// Server implements pb.CloudProviderServer for one node group.
type Server struct {
	pb.UnimplementedCloudProviderServer

	cfg Config
	one one.Client
	uid int
	log *slog.Logger
	m   *Metrics
	now func() time.Time

	// mutMu serialises Increase, Delete and Decrease.
	mutMu sync.Mutex
	// refreshSem serialises refresh(), so a stale listing never lands
	// after a newer one. It is a channel so a waiter can give up.
	refreshSem chan struct{}
	// wake tells the worker that queued > 0. One slot: the worker drains
	// the whole queue after each wake.
	wake chan struct{}

	mu          sync.Mutex
	snapshot    map[int]one.VM    // members from the last listing
	local       map[int]one.VM    // created here, possibly not listed yet
	deleting    map[int]time.Time // terminate-hard already sent
	queued      int               // accepted, not picked up by the worker
	inflight    int               // being allocated now
	busy        int               // jobs taken and not yet finished
	failed      []placeholder     // failed provisions, oldest first
	failedSeq   int               // last placeholder number handed out
	refreshedAt time.Time
	listSeq     uint64 // successful listings so far
	// misses counts, per watched VM id, successful listings in a row that
	// lacked it (see gone.go).
	misses map[int]int

	// pushMu guards the per-VM push state (push.go).
	pushMu sync.Mutex
	pushes map[int]*pushVM

	// expired maps a VM the push timeout terminated to the id of the failed
	// provision standing for it. The VM is kept out of the target only while
	// that placeholder is still in failed. Guarded by mu.
	expired map[int]string
	// lockWait is the longest the push timeout waits for mutMu before it
	// drops its verdict. beforeMut, when set, runs just before a mutMu
	// acquisition in the timeout and in DeleteNodes (a test checkpoint).
	lockWait  time.Duration
	beforeMut func()
}

// New builds a server. uid is the OpenNebula user the client runs as.
func New(cfg Config, client one.Client, uid int, log *slog.Logger, m *Metrics) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.talosAPI() && (cfg.Maintenance == nil || cfg.Nodes == nil) {
		return nil, errors.New("talos-api delivery needs a maintenance client and a Node lister")
	}
	if log == nil {
		log = slog.Default()
	}
	if m == nil {
		m = NewMetrics(nil)
	}
	return &Server{
		cfg: cfg, one: client, uid: uid, log: log, m: m, now: time.Now,
		snapshot: map[int]one.VM{}, local: map[int]one.VM{},
		deleting: map[int]time.Time{}, misses: map[int]int{},
		pushes:     map[int]*pushVM{},
		expired:    map[int]string{},
		lockWait:   time.Second,
		refreshSem: make(chan struct{}, 1), wake: make(chan struct{}, 1),
		// Seeded from the clock so a restart does not reuse placeholder ids.
		failedSeq: int(time.Now().Unix() % 1_000_000_000),
	}, nil
}

// parseProviderID reads "one://<vmid>" with a canonical, unsigned id.
func parseProviderID(pid string) (int, bool) {
	rest, ok := strings.CutPrefix(pid, providerScheme)
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(rest, 10, 31)
	if err != nil || strconv.FormatUint(n, 10) != rest {
		return 0, false
	}
	return int(n), true
}

// ParseProviderID reads "one://<vmid>" by the same rule the RPCs use.
func ParseProviderID(pid string) (int, bool) { return parseProviderID(pid) }

// i32 clamps n into int32; sizes are tiny, so this never bites.
func i32(n int) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	if n < math.MinInt32 {
		return math.MinInt32
	}
	return int32(n) // #nosec G115 -- clamped above
}

func instanceID(id int) string { return providerScheme + strconv.Itoa(id) }

func (s *Server) isMemberVM(v one.VM) bool {
	return v.UID == s.uid && strings.HasPrefix(v.Name, s.cfg.Prefix)
}

func (s *Server) checkGroup(id string) error {
	if id != s.cfg.GroupID {
		return status.Errorf(codes.NotFound, "unknown node group %q", id)
	}
	return nil
}

// ctxErr turns an expired or cancelled request context into a status error.
func ctxErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	return nil
}

// membersLocked returns snapshot and locally created members, by id.
func (s *Server) membersLocked() []one.VM {
	all := make(map[int]one.VM, len(s.snapshot)+len(s.local))
	for id, v := range s.snapshot {
		all[id] = v
	}
	for id, v := range s.local {
		if _, ok := all[id]; !ok {
			all[id] = v
		}
	}
	out := make([]one.VM, 0, len(all))
	for _, v := range all {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// deletingLocked reports a VM that was sent terminate-hard recently enough
// to be trusted to go away.
func (s *Server) deletingLocked(id int, now time.Time) bool {
	t, ok := s.deleting[id]
	return ok && now.Sub(t) <= deletingBound
}

func (s *Server) liveLocked(v one.VM, now time.Time) bool {
	return !s.deletingLocked(v.ID, now) && !v.Terminating()
}

// stoodForLocked reports a VM the push timeout terminated whose failed
// provision is still listed, so the placeholder already counts for it.
func (s *Server) stoodForLocked(id int) bool {
	pid, ok := s.expired[id]
	if !ok {
		return false
	}
	for _, p := range s.failed {
		if p.id == pid {
			return true
		}
	}
	return false
}

func (s *Server) targetLocked() int {
	now := s.now()
	n := s.queued + s.inflight + len(s.failed)
	for _, v := range s.membersLocked() {
		if _, timedOut := s.expired[v.ID]; timedOut {
			// The delete mark only hides it while its placeholder stands.
			if !s.stoodForLocked(v.ID) && !v.Terminating() {
				n++
			}
			continue
		}
		if s.liveLocked(v, now) {
			n++
		}
	}
	return n
}

func (s *Server) gaugesLocked() {
	s.m.Target.Set(float64(s.targetLocked()))
	s.m.Members.Set(float64(len(s.membersLocked())))
	s.m.Queued.Set(float64(s.queued + s.inflight))
	s.m.Placeholders.Set(float64(len(s.failed)))
}

// addPlaceholderLocked records a failed provision.
func (s *Server) addPlaceholderLocked(class int32, code string, cause error) {
	s.failedSeq++
	msg := strings.ToValidUTF8(cause.Error(), "")
	if len(msg) > 200 {
		msg = strings.ToValidUTF8(msg[:200], "") + "..."
	}
	s.failed = append(s.failed, placeholder{
		id: placeholderPrefix + strconv.Itoa(s.failedSeq), created: s.now(),
		class: class, code: code, msg: msg,
	})
}

// dropPlaceholdersLocked removes the placeholders with the given ids and
// returns how many were there.
func (s *Server) dropPlaceholdersLocked(ids map[string]bool) int {
	kept := s.failed[:0]
	for _, p := range s.failed {
		if !ids[p.id] {
			kept = append(kept, p)
		}
	}
	n := len(s.failed) - len(kept)
	s.failed = kept
	return n
}

// expirePlaceholdersLocked drops failed provisions nobody removed in time.
func (s *Server) expirePlaceholdersLocked(now time.Time) {
	old := map[string]bool{}
	for _, p := range s.failed {
		if now.Sub(p.created) > placeholderTTL {
			old[p.id] = true
		}
	}
	for id := range old {
		s.log.Warn("failed provision expired, dropping it", "id", id)
		s.m.PlaceholderExpiries.Inc()
	}
	s.dropPlaceholdersLocked(old)
}

func isPlaceholderID(pid string) bool {
	rest, ok := strings.CutPrefix(pid, placeholderPrefix)
	if !ok {
		return false
	}
	n, err := strconv.ParseUint(rest, 10, 31)
	return err == nil && n > 0 && strconv.FormatUint(n, 10) == rest
}

// forgetLocked drops a VM known to be gone from the local views.
func (s *Server) forgetLocked(id int) {
	delete(s.local, id)
	delete(s.snapshot, id)
}

// listFailed counts a failed listing. It is tolerated until StaleBound
// passes since the last good one.
func (s *Server) listFailed(err error) error {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m.RefreshErrors.Inc()
	s.resetMissesLocked()
	if s.refreshedAt.IsZero() || now.Sub(s.refreshedAt) > s.cfg.StaleBound {
		return fmt.Errorf("opennebula listing failed: %w", err)
	}
	s.expirePlaceholdersLocked(now)
	s.log.Warn("listing failed, serving last snapshot", "err", err)
	return nil
}

// refresh re-lists the VMs within timeout. Waiting for another refresh
// counts against the same budget. The lease count is best effort: its
// failure never fails the listing.
func (s *Server) refresh(ctx context.Context, timeout time.Duration, withLeases bool) error {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	select {
	case s.refreshSem <- struct{}{}:
		defer func() { <-s.refreshSem }()
	case <-cctx.Done():
		return s.listFailed(cctx.Err())
	}
	vms, err := s.one.ListMine(cctx)
	if err != nil {
		return s.listFailed(err)
	}
	// The snapshot is as old as the listing, not the lease lookup after it.
	now := s.now()
	leases, leasesOK := 0, false
	if withLeases {
		var lerr error
		if leases, lerr = s.one.UsedLeases(cctx, s.cfg.VNet); lerr != nil {
			s.m.LeaseErrors.Inc()
			s.log.Warn("lease lookup failed, keeping the last gauge", "err", lerr)
		} else {
			leasesOK = true
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	members := make(map[int]one.VM, len(vms))
	foreign, failed := 0, 0
	for _, v := range vms {
		if v.State == one.StateDone {
			continue
		}
		if strings.HasPrefix(v.Name, s.cfg.Prefix) {
			members[v.ID] = v
			delete(s.local, v.ID)
			if v.InFailure() {
				failed++
			}
		} else {
			foreign++
		}
	}
	for id, v := range s.local {
		if now.Sub(v.Created) > localGrace {
			delete(s.local, id)
		}
	}
	for id, t := range s.deleting {
		if _, ok := members[id]; !ok {
			delete(s.deleting, id)
		} else if now.Sub(t) > deletingBound {
			s.log.Warn("vm still listed after terminate, deletable again", "id", id)
			delete(s.deleting, id)
		}
	}
	s.expirePlaceholdersLocked(now)
	s.countMissesLocked(vms)
	s.snapshot = members
	s.refreshedAt = now
	s.listSeq++
	s.m.ForeignVMs.Set(float64(foreign))
	s.m.FailedVMs.Set(float64(failed))
	if leasesOK {
		s.m.OrphanLeases.Set(float64(leases - len(members)))
	}
	s.m.LastRefresh.Set(float64(now.Unix()))
	s.gaugesLocked()
	return nil
}

// Refresh is part of pb.CloudProviderServer. It must answer inside
// cluster-autoscaler's grpc_timeout, so it only lists VMs and, on a
// timeout or error, serves the last snapshot while it is fresh enough.
func (s *Server) Refresh(ctx context.Context, _ *pb.RefreshRequest) (*pb.RefreshResponse, error) {
	if err := s.refresh(ctx, s.cfg.RefreshRPCTimeout, false); err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return &pb.RefreshResponse{}, nil
}

// Sync lists the VMs and the lease count outside any RPC (startup and the
// background ticker).
func (s *Server) Sync(ctx context.Context) error {
	return s.refresh(ctx, s.cfg.CallTimeout, true)
}

func (s *Server) NodeGroups(context.Context, *pb.NodeGroupsRequest) (*pb.NodeGroupsResponse, error) {
	return &pb.NodeGroupsResponse{NodeGroups: []*pb.NodeGroup{s.group()}}, nil
}

func (s *Server) group() *pb.NodeGroup {
	return &pb.NodeGroup{
		Id: s.cfg.GroupID, MinSize: i32(s.cfg.Min), MaxSize: i32(s.cfg.Max),
		Debug: fmt.Sprintf("prefix=%s vnet=%d", s.cfg.Prefix, s.cfg.VNet),
	}
}

// NodeGroupForNode answers only for current members, by provider id.
func (s *Server) NodeGroupForNode(_ context.Context, req *pb.NodeGroupForNodeRequest) (*pb.NodeGroupForNodeResponse, error) {
	none := &pb.NodeGroupForNodeResponse{NodeGroup: &pb.NodeGroup{}}
	pid := req.GetNode().GetProviderID()
	id, ok := parseProviderID(pid)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.failed {
		if p.id == pid {
			return &pb.NodeGroupForNodeResponse{NodeGroup: s.group()}, nil
		}
	}
	if !ok {
		return none, nil
	}
	for _, v := range s.membersLocked() {
		if v.ID == id {
			return &pb.NodeGroupForNodeResponse{NodeGroup: s.group()}, nil
		}
	}
	return none, nil
}

func (s *Server) PricingNodePrice(context.Context, *pb.PricingNodePriceRequest) (*pb.PricingNodePriceResponse, error) {
	return nil, status.Error(codes.Unimplemented, "pricing is not implemented")
}

func (s *Server) PricingPodPrice(context.Context, *pb.PricingPodPriceRequest) (*pb.PricingPodPriceResponse, error) {
	return nil, status.Error(codes.Unimplemented, "pricing is not implemented")
}

func (s *Server) GPULabel(context.Context, *pb.GPULabelRequest) (*pb.GPULabelResponse, error) {
	return &pb.GPULabelResponse{}, nil
}

func (s *Server) GetAvailableGPUTypes(context.Context, *pb.GetAvailableGPUTypesRequest) (*pb.GetAvailableGPUTypesResponse, error) {
	return &pb.GetAvailableGPUTypesResponse{GpuTypes: map[string]*anypb.Any{}}, nil
}

func (s *Server) Cleanup(context.Context, *pb.CleanupRequest) (*pb.CleanupResponse, error) {
	return &pb.CleanupResponse{}, nil
}

func (s *Server) NodeGroupTargetSize(_ context.Context, req *pb.NodeGroupTargetSizeRequest) (*pb.NodeGroupTargetSizeResponse, error) {
	if err := s.checkGroup(req.GetId()); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return &pb.NodeGroupTargetSizeResponse{TargetSize: i32(s.targetLocked())}, nil
}

// NodeGroupIncreaseSize records the request and returns; the worker
// allocates. The whole delta is accepted or none of it.
func (s *Server) NodeGroupIncreaseSize(ctx context.Context, req *pb.NodeGroupIncreaseSizeRequest) (*pb.NodeGroupIncreaseSizeResponse, error) {
	if err := s.checkGroup(req.GetId()); err != nil {
		return nil, err
	}
	delta := int(req.GetDelta())
	if delta <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "delta must be positive, got %d", delta)
	}
	s.mutMu.Lock()
	defer s.mutMu.Unlock()
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if t := s.targetLocked(); t+delta > s.cfg.Max {
		return nil, status.Errorf(codes.InvalidArgument,
			"target %d + %d exceeds max %d", t, delta, s.cfg.Max)
	}
	s.queued += delta
	s.gaugesLocked()
	select {
	case s.wake <- struct{}{}:
	default:
	}
	return &pb.NodeGroupIncreaseSizeResponse{}, nil
}

// NodeGroupDeleteNodes terminates member VMs and drops failed provisions.
// Every node is checked before any VM is touched, so a refused node deletes
// nothing. Nodes are found by provider id only; a name proves nothing.
func (s *Server) NodeGroupDeleteNodes(ctx context.Context, req *pb.NodeGroupDeleteNodesRequest) (*pb.NodeGroupDeleteNodesResponse, error) {
	if err := s.checkGroup(req.GetId()); err != nil {
		return nil, err
	}
	if s.beforeMut != nil {
		s.beforeMut()
	}
	s.mutMu.Lock()
	defer s.mutMu.Unlock()
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}

	var todo []one.VM
	seen := map[int]bool{}
	dropped := map[string]bool{}
	for _, n := range req.GetNodes() {
		if pid := n.GetProviderID(); isPlaceholderID(pid) {
			dropped[pid] = true
			continue
		}
		id, ok := parseProviderID(n.GetProviderID())
		if !ok {
			return nil, status.Errorf(codes.FailedPrecondition,
				"node %q (provider id %q) is not a member of group %q",
				n.GetName(), n.GetProviderID(), s.cfg.GroupID)
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		v, del, err := s.deletable(ctx, id)
		if err != nil {
			return nil, err
		}
		if del {
			todo = append(todo, v)
		}
	}
	for _, v := range todo {
		if err := s.terminate(ctx, v.ID); err != nil {
			return nil, status.Errorf(codes.Unavailable, "terminate %d: %v", v.ID, err)
		}
		s.log.Info("vm terminate sent", "id", v.ID, "name", v.Name)
	}
	s.mu.Lock()
	s.dropPlaceholdersLocked(dropped)
	s.gaugesLocked()
	s.mu.Unlock()
	return &pb.NodeGroupDeleteNodesResponse{}, nil
}

// deletable returns the VM and whether it is a live member to terminate. It is
// read from OpenNebula, not the snapshot, so a renamed or reassigned VM is
// caught. A VM that is gone or on its way out is fine (false, nil); a VM
// that exists and is not ours is an error.
func (s *Server) deletable(ctx context.Context, id int) (one.VM, bool, error) {
	s.mu.Lock()
	sent := s.deletingLocked(id, s.now())
	s.mu.Unlock()
	if sent {
		s.log.Debug("vm already sent terminate", "id", id)
		return one.VM{}, false, nil
	}
	cctx, cancel := context.WithTimeout(ctx, s.cfg.CallTimeout)
	defer cancel()
	v, err := s.one.Info(cctx, id)
	switch {
	case errors.Is(err, one.ErrNotFound):
		s.forget(id)
		s.log.Debug("vm already gone", "id", id)
		return one.VM{}, false, nil
	case err != nil:
		return one.VM{}, false, status.Errorf(codes.Unavailable, "info %d: %v", id, err)
	case v.State == one.StateDone:
		s.forget(id)
		s.log.Debug("vm already gone", "id", id)
		return one.VM{}, false, nil
	case !s.isMemberVM(v):
		return one.VM{}, false, status.Errorf(codes.FailedPrecondition,
			"vm %d is not a member of group %q", id, s.cfg.GroupID)
	case v.Terminating():
		s.log.Debug("vm already terminating", "id", id)
		return one.VM{}, false, nil
	}
	return v, true, nil
}

func (s *Server) forget(id int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.forgetLocked(id)
}

// terminateCall sends terminate-hard; a VM already gone counts as done.
func (s *Server) terminateCall(ctx context.Context, id int) error {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.CallTimeout)
	defer cancel()
	err := s.one.TerminateHard(cctx, id)
	if err != nil && !errors.Is(err, one.ErrNotFound) {
		s.m.Terminations.WithLabelValues("error").Inc()
		return err
	}
	s.m.Terminations.WithLabelValues("ok").Inc()
	return nil
}

// markDeletedLocked records a sent terminate-hard.
func (s *Server) markDeletedLocked(id int) {
	s.deleting[id] = s.now()
	delete(s.local, id)
}

func (s *Server) terminate(ctx context.Context, id int) error {
	if err := s.terminateCall(ctx, id); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.markDeletedLocked(id)
	return nil
}

// NodeGroupDecreaseTargetSize cancels requests the worker has not picked up,
// then failed provisions; it never deletes a VM. cluster-autoscaler calls it
// when the target exceeds the registered nodes for too long.
func (s *Server) NodeGroupDecreaseTargetSize(ctx context.Context, req *pb.NodeGroupDecreaseTargetSizeRequest) (*pb.NodeGroupDecreaseTargetSizeResponse, error) {
	if err := s.checkGroup(req.GetId()); err != nil {
		return nil, err
	}
	if req.GetDelta() >= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "delta must be negative, got %d", req.GetDelta())
	}
	need := -int64(req.GetDelta())
	s.mutMu.Lock()
	defer s.mutMu.Unlock()
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if avail := int64(s.queued + len(s.failed)); need > avail {
		return nil, status.Errorf(codes.FailedPrecondition,
			"can only cancel %d unfulfilled requests and failed provisions, "+
				"asked for %d; decreasing further would delete existing VMs",
			avail, need)
	}
	fromQueue := min(int(need), s.queued)
	s.queued -= fromQueue
	drop := map[string]bool{}
	for _, p := range s.failed[:int(need)-fromQueue] {
		drop[p.id] = true
	}
	s.dropPlaceholdersLocked(drop)
	s.gaugesLocked()
	return &pb.NodeGroupDecreaseTargetSizeResponse{}, nil
}

func (s *Server) NodeGroupNodes(_ context.Context, req *pb.NodeGroupNodesRequest) (*pb.NodeGroupNodesResponse, error) {
	if err := s.checkGroup(req.GetId()); err != nil {
		return nil, err
	}
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*pb.Instance
	for _, v := range s.membersLocked() {
		out = append(out, &pb.Instance{
			Id: instanceID(v.ID), Status: s.cfg.instanceStatus(v, s.deletingLocked(v.ID, now), now),
		})
	}
	for _, p := range s.failed {
		out = append(out, &pb.Instance{
			Id: p.id, Status: failedStatus(p.class, p.code, p.msg),
		})
	}
	return &pb.NodeGroupNodesResponse{Instances: out}, nil
}

func (s *Server) NodeGroupTemplateNodeInfo(_ context.Context, req *pb.NodeGroupTemplateNodeInfoRequest) (*pb.NodeGroupTemplateNodeInfoResponse, error) {
	if err := s.checkGroup(req.GetId()); err != nil {
		return nil, err
	}
	node, err := s.cfg.templateNode()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	b, err := node.Marshal()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &pb.NodeGroupTemplateNodeInfoResponse{NodeBytes: b}, nil
}

func (s *Server) NodeGroupGetOptions(context.Context, *pb.NodeGroupAutoscalingOptionsRequest) (*pb.NodeGroupAutoscalingOptionsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "using the autoscaler defaults")
}

const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"

func randomSuffix() (string, error) {
	b := make([]byte, suffixLen)
	for i := range b {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(len(alphabet))))
		if err != nil {
			return "", err
		}
		b[i] = alphabet[n.Int64()]
	}
	return string(b), nil
}

// Run starts the allocation worker and blocks until ctx is done.
func (s *Server) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		}
		for ctx.Err() == nil && s.take() {
			s.handleJob(ctx)
			s.mu.Lock()
			s.busy--
			s.mu.Unlock()
		}
	}
}

// take moves one queued request to in-flight.
func (s *Server) take() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.queued == 0 {
		return false
	}
	s.queued--
	s.inflight++
	s.busy++
	return true
}

// handleJob provisions one VM. inflight is released in the same critical
// section that makes the new VM visible, so the target never counts it
// twice.
func (s *Server) handleJob(ctx context.Context) {
	suffix, err := randomSuffix()
	if err != nil {
		s.allocFailed(errClassOther, "one-provision-failed", err)
		return
	}
	name := s.cfg.Prefix + suffix
	call := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(ctx, s.cfg.CallTimeout)
	}
	cctx, cancel := call()
	id, err := s.one.Allocate(cctx, s.cfg.allocateTemplate(name), true)
	cancel()
	if err != nil {
		s.allocFailed(errClassOutOfResources, "one-allocate-failed",
			fmt.Errorf("allocate %s: %w", name, err))
		return
	}
	s.mu.Lock()
	s.local[id] = one.VM{ID: id, UID: s.uid, Name: name, State: one.StateHold,
		Created: s.now()}
	s.inflight--
	s.gaugesLocked()
	s.mu.Unlock()

	if step, err := s.configure(id, name, call); err != nil {
		s.rollback(ctx, id, fmt.Errorf("%s vm %d: %w", step, id, err))
		return
	}
	s.m.Allocations.WithLabelValues("ok").Inc()
	if s.cfg.KeepOnHold {
		s.log.Info("vm created and left on hold", "id", id, "name", name)
		return
	}
	s.mu.Lock()
	if v, ok := s.local[id]; ok {
		v.State = one.StatePending
		s.local[id] = v
	}
	s.mu.Unlock()
	s.log.Info("vm created", "id", id, "name", name)
}

// configure mints the VM's bootstrap token when enabled, sets the user data
// of a HOLD VM and releases it unless KeepOnHold is set. With delivery by
// push it only releases. It returns the failing step.
func (s *Server) configure(id int, name string, call func() (context.Context, context.CancelFunc)) (string, error) {
	if s.cfg.talosAPI() {
		// The config is pushed once the VM runs (push.go): nothing to mint
		// or write here.
		return s.release(id, call)
	}
	token := ""
	if s.cfg.Tokens != nil {
		cctx, cancel := call()
		tok, err := s.cfg.Tokens.Mint(cctx, id, name)
		cancel()
		if err != nil {
			s.m.BootstrapErrors.Inc()
			return "mint bootstrap token for", err
		}
		s.m.BootstrapMinted.Inc()
		token = tok.Value()
	}
	ud, err := userdata.Patch(s.cfg.WorkerConfig, instanceID(id), token)
	if err != nil {
		return "user data for", err
	}
	cctx, cancel := call()
	err = s.one.UpdateContext(cctx, id, contextTemplate(ud))
	cancel()
	if err != nil {
		return "update context of", err
	}
	return s.release(id, call)
}

// release moves a HOLD VM to PENDING unless KeepOnHold is set.
func (s *Server) release(id int, call func() (context.Context, context.CancelFunc)) (string, error) {
	if s.cfg.KeepOnHold {
		return "", nil
	}
	cctx, cancel := call()
	err := s.one.Release(cctx, id)
	cancel()
	if err != nil {
		return "release", err
	}
	return "", nil
}

// allocFailed ends an in-flight request that never got a VM. It stays in
// the target as a placeholder with error info.
func (s *Server) allocFailed(class int32, code string, cause error) {
	s.m.Allocations.WithLabelValues("error").Inc()
	s.log.Error("allocation failed", "err", cause)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inflight--
	s.addPlaceholderLocked(class, code, cause)
	s.gaugesLocked()
}

// rollback terminates a VM whose provisioning failed and leaves a
// placeholder in its place. If terminate fails too the VM stays as a
// member, so it is still counted and later cleaned up.
func (s *Server) rollback(ctx context.Context, id int, cause error) {
	s.m.Allocations.WithLabelValues("error").Inc()
	terr := s.terminateCall(ctx, id)
	s.mu.Lock()
	defer s.mu.Unlock()
	if terr != nil {
		s.log.Error("provisioning failed and terminate failed", "id", id,
			"err", cause, "terminate_err", terr)
		return
	}
	s.log.Error("provisioning failed, vm terminated", "id", id, "err", cause)
	s.markDeletedLocked(id)
	s.addPlaceholderLocked(errClassOther, "one-provision-failed", cause)
	s.gaugesLocked()
}

// Idle reports whether no request is queued or being allocated.
func (s *Server) Idle() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.queued == 0 && s.inflight == 0 && s.busy == 0
}

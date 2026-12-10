// Package csrapprove approves the kubelet serving certificate requests of
// pool Nodes, pairing the node name with the NIC addresses OpenNebula lists
// for that VM, and their node client requests, pairing the bootstrap token
// with the VM it was minted for. A generic approver can do neither.
package csrapprove

import (
	"context"
	"crypto/x509"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	certv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	certinformers "k8s.io/client-go/informers/certificates/v1"
	"k8s.io/client-go/kubernetes"
	typedcertv1 "k8s.io/client-go/kubernetes/typed/certificates/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"github.com/alekc/one-autoscaler-provider/internal/one"
)

const (
	nodeUserPrefix      = "system:node:"
	bootstrapUserPrefix = "system:bootstrap:"
	nodesGroup          = "system:nodes"
	// maxExpirationSeconds is 367 days, a year plus slack.
	maxExpirationSeconds = 367 * 24 * 60 * 60
	// giveUpAfter bounds the retries of a request, from its creation.
	giveUpAfter   = 10 * time.Minute
	approveReason = "OneAutoscalerProviderApprove"
	// mintSkew is the clock skew allowed between a CSR's creation time, set
	// by the API server, and the provider's record of the token's mint.
	mintSkew = time.Minute
)

// Reasons a request is left Pending, the values of the reason label.
const (
	ReasonInvalidRequest = "invalid_request"
	ReasonSubject        = "subject"
	ReasonGroups         = "groups"
	ReasonUsages         = "usages"
	ReasonSANs           = "sans"
	ReasonExpiration     = "expiration"
	ReasonVMNotUnique    = "vm_not_unique"
	ReasonIPMismatch     = "ip_mismatch"
	ReasonListingStale   = "listing_stale"
	ReasonVMNotFound     = "vm_not_found"
	ReasonVMNotActive    = "vm_not_active"
	ReasonUnknownToken   = "unknown_token"
	ReasonStaleToken     = "stale_token"
	ReasonTooOld         = "too_old"
)

var reasons = []string{
	ReasonInvalidRequest, ReasonSubject, ReasonGroups, ReasonUsages, ReasonSANs,
	ReasonExpiration, ReasonVMNotUnique, ReasonIPMismatch, ReasonListingStale,
	ReasonVMNotFound, ReasonVMNotActive,
}

var clientReasons = []string{
	ReasonInvalidRequest, ReasonSubject, ReasonGroups, ReasonUsages, ReasonSANs,
	ReasonExpiration, ReasonUnknownToken, ReasonStaleToken, ReasonTooOld,
}

var allowedUsages = []certv1.KeyUsage{
	certv1.UsageDigitalSignature, certv1.UsageKeyEncipherment, certv1.UsageServerAuth,
}

var allowedClientUsages = []certv1.KeyUsage{
	certv1.UsageDigitalSignature, certv1.UsageKeyEncipherment, certv1.UsageClientAuth,
}

var (
	oidCommonName   = asn1.ObjectIdentifier{2, 5, 4, 3}
	oidOrganization = asn1.ObjectIdentifier{2, 5, 4, 10}
)

// Listing reads the provider's cached VM listing (provider.Server). It must
// never call OpenNebula.
type Listing interface {
	PoolVMsByName(name string) (vms []one.VM, fresh bool)
}

// Tokens resolves the id of a bootstrap token this process minted to the
// name of its VM and the mint time (bootstrap.Registry).
type Tokens interface {
	Lookup(id string) (vmName string, minted time.Time, ok bool)
}

// Config selects the requests the approver handles.
type Config struct {
	Prefix      string // VM name prefix, so Node name prefix
	CallTimeout time.Duration
	// Serving approves kubelet serving CSRs of pool Nodes.
	Serving bool
	// Client approves node client CSRs made with a minted bootstrap token.
	Client bool
	// TokenGroups are the auth-extra-groups every minted token carries.
	TokenGroups []string
}

// Validate rejects a config the approver cannot run with.
func (c Config) Validate() error {
	var errs []error
	if c.Prefix == "" {
		errs = append(errs, errors.New("csr approve: name prefix is required"))
	}
	if c.CallTimeout <= 0 {
		errs = append(errs, errors.New("csr approve: call timeout must be > 0"))
	}
	if !c.Serving && !c.Client {
		errs = append(errs, errors.New("csr approve: neither serving nor client approval is on"))
	}
	if c.Client && len(c.TokenGroups) == 0 {
		errs = append(errs, errors.New("csr approve: client approval needs the token groups"))
	}
	return errors.Join(errs...)
}

// Metrics holds the approver's Prometheus collectors.
type Metrics struct {
	Approved       prometheus.Counter
	Rejected       *prometheus.CounterVec
	ClientApproved prometheus.Counter
	ClientRejected *prometheus.CounterVec
	Errors         prometheus.Counter
}

// NewMetrics creates the collectors and registers them when reg is not nil.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Approved: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "one_autoscaler_csr_approved_total",
			Help: "Kubelet serving CSRs of pool Nodes approved."}),
		Rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "one_autoscaler_csr_rejected_total",
			Help: "Kubelet serving CSRs of pool Nodes left Pending, by reason."},
			[]string{"reason"}),
		ClientApproved: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "one_autoscaler_csr_client_approved_total",
			Help: "Node client CSRs made with a minted bootstrap token approved."}),
		ClientRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "one_autoscaler_csr_client_rejected_total",
			Help: "Node client CSRs of pool bootstrap tokens left Pending, by reason."},
			[]string{"reason"}),
		Errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "one_autoscaler_csr_errors_total",
			Help: "Failed CSR approval calls."}),
	}
	for _, r := range reasons {
		m.Rejected.WithLabelValues(r)
	}
	for _, r := range clientReasons {
		m.ClientRejected.WithLabelValues(r)
	}
	if reg != nil {
		reg.MustRegister(m.Approved, m.Rejected, m.ClientApproved, m.ClientRejected, m.Errors)
	}
	return m
}

// counters are the approval and rejection counters of one signer.
type counters struct {
	approved prometheus.Counter
	rejected *prometheus.CounterVec
}

// Approver watches kubelet serving and node client CSRs and approves those of
// pool Nodes that pass every check. It never denies a request.
type Approver struct {
	cfg       Config
	csrs      typedcertv1.CertificateSigningRequestInterface
	vms       Listing
	tokens    Tokens
	log       *slog.Logger
	m         *Metrics
	now       func() time.Time
	informers []cache.SharedIndexInformer
	queue     workqueue.TypedRateLimitingInterface[string]

	mu sync.Mutex
	// done holds requests already reported as not approved, so a relist
	// does not log and count them again. Pruned on delete.
	done map[types.UID]bool
	// failed holds requests whose approval write failed and is retried; the
	// value is true when the last failure was a conflict.
	failed map[types.UID]bool
}

// New builds an approver with one informer per enabled signer. tokens may be
// nil unless client approval is on. Nothing runs until Run.
func New(cfg Config, client kubernetes.Interface, vms Listing, tokens Tokens,
	log *slog.Logger, m *Metrics) (*Approver, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Client && tokens == nil {
		return nil, errors.New("csr approve: client approval needs the token registry")
	}
	if log == nil {
		log = slog.Default()
	}
	if m == nil {
		m = NewMetrics(nil)
	}
	a := &Approver{
		cfg: cfg, csrs: client.CertificatesV1().CertificateSigningRequests(),
		vms: vms, tokens: tokens, log: log, m: m, now: time.Now,
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, 30*time.Second),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "csr-approve"}),
		done: map[types.UID]bool{}, failed: map[types.UID]bool{},
	}
	var signers []string
	if cfg.Serving {
		signers = append(signers, certv1.KubeletServingSignerName)
	}
	if cfg.Client {
		signers = append(signers, certv1.KubeAPIServerClientKubeletSignerName)
	}
	for _, signer := range signers {
		sel := fields.OneTermEqualSelector("spec.signerName", signer).String()
		// No resync: a periodic resync would report every rejection again.
		inf := certinformers.NewFilteredCertificateSigningRequestInformer(client, 0,
			cache.Indexers{}, func(o *metav1.ListOptions) { o.FieldSelector = sel })
		if _, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    a.enqueue,
			UpdateFunc: func(_, obj any) { a.enqueue(obj) },
			DeleteFunc: a.forget,
		}); err != nil {
			return nil, err
		}
		a.informers = append(a.informers, inf)
	}
	return a, nil
}

func (a *Approver) enqueue(obj any) {
	if key, err := cache.MetaNamespaceKeyFunc(obj); err == nil {
		a.queue.Add(key)
	}
}

func (a *Approver) forget(obj any) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	if csr, ok := obj.(*certv1.CertificateSigningRequest); ok {
		a.mu.Lock()
		delete(a.done, csr.UID)
		delete(a.failed, csr.UID)
		a.mu.Unlock()
	}
}

// Run watches CSRs and handles them in one worker until ctx is done.
func (a *Approver) Run(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	defer a.queue.ShutDown()
	synced := make([]cache.InformerSynced, 0, len(a.informers))
	for _, inf := range a.informers {
		wg.Add(1)
		go func() { defer wg.Done(); inf.Run(ctx.Done()) }()
		synced = append(synced, inf.HasSynced)
	}
	if !cache.WaitForCacheSync(ctx.Done(), synced...) {
		return
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			if !a.next(ctx) {
				return
			}
		}
	}()
	<-ctx.Done()
}

func (a *Approver) next(ctx context.Context) bool {
	key, quit := a.queue.Get()
	if quit {
		return false
	}
	defer a.queue.Done(key)
	if a.sync(ctx, key) {
		a.queue.AddRateLimited(key)
	} else {
		a.queue.Forget(key)
	}
	return true
}

// sync handles the cached CSR under key and reports whether to retry. A CSR
// has one signer, so at most one informer holds it.
func (a *Approver) sync(ctx context.Context, key string) bool {
	for _, inf := range a.informers {
		obj, ok, err := inf.GetIndexer().GetByKey(key)
		if err != nil || !ok {
			continue
		}
		if csr, ok := obj.(*certv1.CertificateSigningRequest); ok {
			return a.handle(ctx, csr)
		}
	}
	return false
}

// verdict is why a request is not approved; retry marks a reason that may
// resolve once the listing catches up. msg is the approval message.
type verdict struct {
	reason, detail string
	retry          bool
	msg            string
	attrs          []any
}

// handle decides one CSR and reports whether to retry it later.
func (a *Approver) handle(ctx context.Context, csr *certv1.CertificateSigningRequest) bool {
	// Shutting down: items still drained from the queue are dropped quietly.
	if ctx.Err() != nil || a.isDone(csr.UID) || finished(csr) {
		return false
	}
	switch {
	case csr.Spec.SignerName == certv1.KubeletServingSignerName && a.cfg.Serving:
		return a.handleServing(ctx, csr)
	case csr.Spec.SignerName == certv1.KubeAPIServerClientKubeletSignerName && a.cfg.Client:
		return a.handleClient(ctx, csr)
	}
	a.log.Debug("csr of another signer ignored", "csr", csr.Name)
	return false
}

func (a *Approver) handleServing(ctx context.Context, csr *certv1.CertificateSigningRequest) bool {
	node, ok := strings.CutPrefix(csr.Spec.Username, nodeUserPrefix)
	if !ok || !strings.HasPrefix(node, a.cfg.Prefix) {
		a.log.Debug("csr of a non-pool user ignored", "csr", csr.Name)
		return false
	}
	return a.decide(ctx, csr, node, a.check(csr, node),
		counters{a.m.Approved, a.m.Rejected})
}

// handleClient ignores a request of a token that is neither minted here nor
// in the pool groups: it is a static node's, for another approver.
func (a *Approver) handleClient(ctx context.Context, csr *certv1.CertificateSigningRequest) bool {
	id, ok := strings.CutPrefix(csr.Spec.Username, bootstrapUserPrefix)
	if !ok {
		a.log.Debug("client csr not made with a bootstrap token ignored", "csr", csr.Name)
		return false
	}
	vm, minted, known := a.tokens.Lookup(id)
	pool := containsAll(csr.Spec.Groups, a.cfg.TokenGroups)
	if !known && !pool {
		a.log.Debug("client csr of a non-pool token ignored", "csr", csr.Name)
		return false
	}
	// A write that kept failing ends as a give-up, as on the serving path.
	if conflict, ok := a.lastFailure(csr.UID); ok && !a.inWindow(csr) {
		a.giveUp(csr, vm, conflict)
		return false
	}
	v := a.checkClient(csr, tokenRecord{vm: vm, minted: minted, known: known}, pool)
	v.attrs = append(v.attrs, "token_id", id)
	return a.decide(ctx, csr, vm, v, counters{a.m.ClientApproved, a.m.ClientRejected})
}

// tokenRecord is what the registry holds for the token of a request.
type tokenRecord struct {
	vm     string
	minted time.Time
	known  bool
}

// decide approves the request when v has no reason, and otherwise retries it
// or reports it once.
func (a *Approver) decide(ctx context.Context, csr *certv1.CertificateSigningRequest,
	node string, v verdict, c counters) bool {
	if v.reason == "" {
		return a.approve(ctx, csr, node, v, c.approved)
	}
	if v.retry && a.inWindow(csr) {
		a.log.Debug("csr not approvable yet", "csr", csr.Name, "node", node,
			"reason", v.reason)
		return true
	}
	a.markDone(csr.UID)
	c.rejected.WithLabelValues(v.reason).Inc()
	msg := "csr not approved"
	if v.retry {
		msg = "csr not approved, gave up waiting"
	}
	a.log.Info(msg, append([]any{"csr", csr.Name, "signer", csr.Spec.SignerName,
		"node", node, "reason", v.reason, "detail", v.detail}, v.attrs...)...)
	return false
}

func (a *Approver) inWindow(csr *certv1.CertificateSigningRequest) bool {
	return a.now().Sub(csr.CreationTimestamp.Time) < giveUpAfter
}

func (a *Approver) isDone(uid types.UID) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.done[uid]
}

func (a *Approver) markDone(uid types.UID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.done[uid] = true
	delete(a.failed, uid)
}

func (a *Approver) markFailed(uid types.UID, conflict bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.failed[uid] = conflict
}

// lastFailure reports whether an approval write of the request failed, and
// whether that failure was a conflict.
func (a *Approver) lastFailure(uid types.UID) (conflict, ok bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	conflict, ok = a.failed[uid]
	return conflict, ok
}

// finished reports a request that is approved, denied, failed or issued.
func finished(csr *certv1.CertificateSigningRequest) bool {
	if len(csr.Status.Certificate) > 0 {
		return true
	}
	for _, c := range csr.Status.Conditions {
		switch c.Type {
		case certv1.CertificateApproved, certv1.CertificateDenied, certv1.CertificateFailed:
			return true
		}
	}
	return false
}

func containsAll(have, want []string) bool {
	for _, w := range want {
		if !slices.Contains(have, w) {
			return false
		}
	}
	return true
}

// check returns an empty reason when the serving request may be approved for
// node.
func (a *Approver) check(csr *certv1.CertificateSigningRequest, node string) verdict {
	req, v := parseRequest(csr, node)
	if v.reason != "" {
		return v
	}
	vms, fresh := a.vms.PoolVMsByName(node)
	switch {
	case !fresh:
		return verdict{reason: ReasonListingStale, retry: true,
			detail: "no fresh OpenNebula listing"}
	case len(vms) == 0:
		return verdict{reason: ReasonVMNotFound, retry: true,
			detail: "no pool VM of that name"}
	case len(vms) > 1:
		return verdict{reason: ReasonVMNotUnique,
			detail: fmt.Sprintf("%d pool VMs share the name", len(vms))}
	}
	vm := vms[0]
	if vm.State != one.StateActive || vm.Terminating() || vm.InFailure() {
		return verdict{reason: ReasonVMNotActive, retry: true,
			detail: fmt.Sprintf("vm %d in state %d lcm %d", vm.ID, vm.State, vm.LCMState)}
	}
	for _, ip := range req.IPAddresses {
		addr, ok := netip.AddrFromSlice(ip)
		if !ok || !slices.Contains(vm.IPs, addr.Unmap()) {
			return verdict{reason: ReasonIPMismatch,
				detail: fmt.Sprintf("ip %s is not a NIC address of vm %d", ip, vm.ID)}
		}
	}
	return verdict{attrs: []any{"vmid", vm.ID},
		msg: fmt.Sprintf("IP SANs belong to OpenNebula VM %d named %s", vm.ID, node)}
}

// decodeRequest parses the PEM request and checks its signature.
func decodeRequest(csr *certv1.CertificateSigningRequest) (*x509.CertificateRequest, string) {
	block, _ := pem.Decode(csr.Spec.Request)
	if block == nil || block.Type != "CERTIFICATE REQUEST" {
		return nil, "no PEM CERTIFICATE REQUEST"
	}
	req, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, err.Error()
	}
	if err := req.CheckSignature(); err != nil {
		return nil, err.Error()
	}
	return req, ""
}

// parseRequest checks everything that does not need the listing.
func parseRequest(csr *certv1.CertificateSigningRequest, node string) (*x509.CertificateRequest, verdict) {
	bad := func(reason, detail string) (*x509.CertificateRequest, verdict) {
		return nil, verdict{reason: reason, detail: detail}
	}
	req, detail := decodeRequest(csr)
	if req == nil {
		return bad(ReasonInvalidRequest, detail)
	}
	if req.Subject.CommonName != csr.Spec.Username {
		return bad(ReasonSubject, "common name is not the username")
	}
	if !slices.Equal(req.Subject.Organization, []string{nodesGroup}) {
		return bad(ReasonSubject, "organization is not exactly "+nodesGroup)
	}
	if !slices.Contains(csr.Spec.Groups, nodesGroup) {
		return bad(ReasonGroups, "requester is not in "+nodesGroup)
	}
	if !slices.Contains(csr.Spec.Usages, certv1.UsageServerAuth) ||
		!slices.Contains(csr.Spec.Usages, certv1.UsageDigitalSignature) {
		return bad(ReasonUsages, "server auth or digital signature usage missing")
	}
	for _, u := range csr.Spec.Usages {
		if !slices.Contains(allowedUsages, u) {
			return bad(ReasonUsages, "usage "+string(u)+" not allowed")
		}
	}
	switch {
	case len(req.EmailAddresses) > 0 || len(req.URIs) > 0:
		return bad(ReasonSANs, "email or URI SAN")
	case len(req.IPAddresses) == 0:
		return bad(ReasonSANs, "no IP SAN")
	case len(req.DNSNames) > 1:
		return bad(ReasonSANs, "more than one DNS SAN")
	case len(req.DNSNames) == 1 && req.DNSNames[0] != node:
		return bad(ReasonSANs, "DNS SAN is not the node name")
	}
	if e := csr.Spec.ExpirationSeconds; e != nil && *e > maxExpirationSeconds {
		return bad(ReasonExpiration, fmt.Sprintf("expirationSeconds %d", *e))
	}
	return req, verdict{}
}

// checkClient returns an empty reason when the client request of the token
// tok may be approved; pool reports the token groups in spec.groups.
func (a *Approver) checkClient(csr *certv1.CertificateSigningRequest, tok tokenRecord, pool bool) verdict {
	bad := func(reason, detail string) verdict { return verdict{reason: reason, detail: detail} }
	switch {
	case !a.inWindow(csr):
		return bad(ReasonTooOld, "created more than "+giveUpAfter.String()+" ago")
	case !tok.known:
		return bad(ReasonUnknownToken, "token not minted by this process")
	case csr.CreationTimestamp.Time.Before(tok.minted.Add(-mintSkew)):
		// The id was reused: an earlier token of that id made this request.
		return bad(ReasonStaleToken, "request older than the token's mint at "+
			tok.minted.UTC().Format(time.RFC3339))
	case !pool:
		return bad(ReasonGroups, "requester lacks a bootstrap token group")
	case !strings.HasPrefix(tok.vm, a.cfg.Prefix):
		return bad(ReasonSubject, "token VM name lacks the pool prefix")
	}
	req, detail := decodeRequest(csr)
	if req == nil {
		return bad(ReasonInvalidRequest, detail)
	}
	if d := clientSubject(req, nodeUserPrefix+tok.vm); d != "" {
		return bad(ReasonSubject, d)
	}
	if len(req.DNSNames)+len(req.IPAddresses)+len(req.EmailAddresses)+len(req.URIs) > 0 {
		return bad(ReasonSANs, "client request with a SAN")
	}
	if !slices.Contains(csr.Spec.Usages, certv1.UsageClientAuth) ||
		!slices.Contains(csr.Spec.Usages, certv1.UsageDigitalSignature) {
		return bad(ReasonUsages, "client auth or digital signature usage missing")
	}
	for _, u := range csr.Spec.Usages {
		if !slices.Contains(allowedClientUsages, u) {
			return bad(ReasonUsages, "usage "+string(u)+" not allowed")
		}
	}
	if e := csr.Spec.ExpirationSeconds; e != nil && *e > maxExpirationSeconds {
		return bad(ReasonExpiration, fmt.Sprintf("expirationSeconds %d", *e))
	}
	return verdict{msg: "one-autoscaler-provider minted the bootstrap token for VM " + tok.vm}
}

// clientSubject returns why the subject is not exactly CN=cn, O=system:nodes,
// or "" when it is.
func clientSubject(req *x509.CertificateRequest, cn string) string {
	if req.Subject.CommonName != cn {
		return "common name is not " + cn
	}
	if !slices.Equal(req.Subject.Organization, []string{nodesGroup}) {
		return "organization is not exactly " + nodesGroup
	}
	cns, orgs := 0, 0
	for _, at := range req.Subject.Names {
		switch {
		case at.Type.Equal(oidCommonName):
			cns++
		case at.Type.Equal(oidOrganization):
			orgs++
		default:
			return "subject attribute " + at.Type.String() + " not allowed"
		}
	}
	if cns != 1 || orgs != 1 {
		return fmt.Sprintf("%d common names and %d organizations, want one of each", cns, orgs)
	}
	return ""
}

// approve adds the Approved condition and reports whether to retry.
func (a *Approver) approve(ctx context.Context, csr *certv1.CertificateSigningRequest,
	node string, v verdict, approved prometheus.Counter) bool {
	cp := csr.DeepCopy()
	cp.Status.Conditions = append(cp.Status.Conditions, certv1.CertificateSigningRequestCondition{
		Type: certv1.CertificateApproved, Status: corev1.ConditionTrue,
		Reason:         approveReason,
		Message:        v.msg,
		LastUpdateTime: metav1.NewTime(a.now()),
	})
	cctx, cancel := context.WithTimeout(ctx, a.cfg.CallTimeout)
	defer cancel()
	_, err := a.csrs.UpdateApproval(cctx, cp.Name, cp, metav1.UpdateOptions{})
	conflict := false
	switch {
	case err == nil:
		// A stale cached copy queued meanwhile must not be decided again.
		a.markDone(csr.UID)
		approved.Inc()
		a.log.Info("csr approved", append([]any{"csr", csr.Name,
			"signer", csr.Spec.SignerName, "node", node}, v.attrs...)...)
		return false
	case apierrors.IsNotFound(err):
		return false
	case apierrors.IsForbidden(err) || apierrors.IsInvalid(err):
		// RBAC or an admission policy refused it; retrying cannot help.
		a.markDone(csr.UID)
		a.m.Errors.Inc()
		a.log.Warn("csr approval refused", "csr", csr.Name, "node", node, "err", err)
		return false
	case apierrors.IsConflict(err):
		conflict = true
		a.log.Info("csr changed since it was read, retrying", "csr", csr.Name)
	default:
		a.m.Errors.Inc()
		a.log.Warn("csr approval failed", "csr", csr.Name, "err", err)
	}
	if a.inWindow(csr) {
		a.markFailed(csr.UID, conflict)
		return true
	}
	a.giveUp(csr, node, conflict)
	return false
}

// giveUp ends the retries of a request whose approval write kept failing.
func (a *Approver) giveUp(csr *certv1.CertificateSigningRequest, node string, conflict bool) {
	a.markDone(csr.UID)
	if conflict {
		// A transient failure was counted when it happened; a conflict was not.
		a.m.Errors.Inc()
	}
	a.log.Info("csr approval gave up", "csr", csr.Name, "node", node)
}

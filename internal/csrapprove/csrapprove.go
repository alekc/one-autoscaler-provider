// Package csrapprove approves the kubelet serving certificate requests of
// pool Nodes. It pairs the node name with the NIC addresses OpenNebula lists
// for the VM of that name, which a generic approver cannot do.
package csrapprove

import (
	"context"
	"crypto/x509"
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
	nodeUserPrefix = "system:node:"
	nodesGroup     = "system:nodes"
	// maxExpirationSeconds is 367 days, a year plus slack.
	maxExpirationSeconds = 367 * 24 * 60 * 60
	// giveUpAfter bounds the retries of a request, from its creation.
	giveUpAfter   = 10 * time.Minute
	approveReason = "OneAutoscalerProviderApprove"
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
)

var reasons = []string{
	ReasonInvalidRequest, ReasonSubject, ReasonGroups, ReasonUsages, ReasonSANs,
	ReasonExpiration, ReasonVMNotUnique, ReasonIPMismatch, ReasonListingStale,
	ReasonVMNotFound, ReasonVMNotActive,
}

var allowedUsages = []certv1.KeyUsage{
	certv1.UsageDigitalSignature, certv1.UsageKeyEncipherment, certv1.UsageServerAuth,
}

// Listing reads the provider's cached VM listing (provider.Server). It must
// never call OpenNebula.
type Listing interface {
	PoolVMsByName(name string) (vms []one.VM, fresh bool)
}

// Config selects the requests the approver handles.
type Config struct {
	Prefix      string // VM name prefix, so Node name prefix
	CallTimeout time.Duration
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
	return errors.Join(errs...)
}

// Metrics holds the approver's Prometheus collectors.
type Metrics struct {
	Approved prometheus.Counter
	Rejected *prometheus.CounterVec
	Errors   prometheus.Counter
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
		Errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "one_autoscaler_csr_errors_total",
			Help: "Failed CSR approval calls."}),
	}
	for _, r := range reasons {
		m.Rejected.WithLabelValues(r)
	}
	if reg != nil {
		reg.MustRegister(m.Approved, m.Rejected, m.Errors)
	}
	return m
}

// Approver watches kubelet serving CSRs and approves those of pool Nodes
// whose IP SANs all belong to that Node's VM. It never denies a request.
type Approver struct {
	cfg      Config
	csrs     typedcertv1.CertificateSigningRequestInterface
	vms      Listing
	log      *slog.Logger
	m        *Metrics
	now      func() time.Time
	informer cache.SharedIndexInformer
	queue    workqueue.TypedRateLimitingInterface[string]

	mu sync.Mutex
	// done holds requests already reported as not approved, so a relist
	// does not log and count them again. Pruned on delete.
	done map[types.UID]bool
}

// New builds an approver. Nothing runs until Run.
func New(cfg Config, client kubernetes.Interface, vms Listing, log *slog.Logger, m *Metrics) (*Approver, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if log == nil {
		log = slog.Default()
	}
	if m == nil {
		m = NewMetrics(nil)
	}
	sel := fields.OneTermEqualSelector("spec.signerName", certv1.KubeletServingSignerName).String()
	// No resync: a periodic resync would report every rejection again.
	inf := certinformers.NewFilteredCertificateSigningRequestInformer(client, 0,
		cache.Indexers{}, func(o *metav1.ListOptions) { o.FieldSelector = sel })
	a := &Approver{
		cfg: cfg, csrs: client.CertificatesV1().CertificateSigningRequests(),
		vms: vms, log: log, m: m, now: time.Now, informer: inf,
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, 30*time.Second),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "csr-approve"}),
		done: map[types.UID]bool{},
	}
	if _, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    a.enqueue,
		UpdateFunc: func(_, obj any) { a.enqueue(obj) },
		DeleteFunc: a.forget,
	}); err != nil {
		return nil, err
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
		a.mu.Unlock()
	}
}

// Run watches CSRs and handles them in one worker until ctx is done.
func (a *Approver) Run(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	defer a.queue.ShutDown()
	wg.Add(1)
	go func() { defer wg.Done(); a.informer.Run(ctx.Done()) }()
	if !cache.WaitForCacheSync(ctx.Done(), a.informer.HasSynced) {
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

// sync handles the cached CSR under key and reports whether to retry.
func (a *Approver) sync(ctx context.Context, key string) bool {
	obj, ok, err := a.informer.GetIndexer().GetByKey(key)
	if err != nil || !ok {
		return false
	}
	csr, ok := obj.(*certv1.CertificateSigningRequest)
	if !ok {
		return false
	}
	return a.handle(ctx, csr)
}

// verdict is why a request is not approved; retry marks a reason that may
// resolve once the listing catches up.
type verdict struct {
	reason, detail string
	retry          bool
	vmID           int
}

// handle decides one CSR and reports whether to retry it later.
func (a *Approver) handle(ctx context.Context, csr *certv1.CertificateSigningRequest) bool {
	// Shutting down: items still drained from the queue are dropped quietly.
	if ctx.Err() != nil || a.isDone(csr.UID) || finished(csr) {
		return false
	}
	if csr.Spec.SignerName != certv1.KubeletServingSignerName {
		a.log.Debug("csr of another signer ignored", "csr", csr.Name)
		return false
	}
	node, ok := strings.CutPrefix(csr.Spec.Username, nodeUserPrefix)
	if !ok || !strings.HasPrefix(node, a.cfg.Prefix) {
		a.log.Debug("csr of a non-pool user ignored", "csr", csr.Name)
		return false
	}
	v := a.check(csr, node)
	if v.reason == "" {
		return a.approve(ctx, csr, node, v.vmID)
	}
	if v.retry && a.inWindow(csr) {
		a.log.Debug("csr not approvable yet", "csr", csr.Name, "node", node,
			"reason", v.reason)
		return true
	}
	a.markDone(csr.UID)
	a.m.Rejected.WithLabelValues(v.reason).Inc()
	msg := "csr not approved"
	if v.retry {
		msg = "csr not approved, gave up waiting"
	}
	a.log.Info(msg, "csr", csr.Name, "node", node, "reason", v.reason,
		"detail", v.detail)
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

// check returns an empty reason and the VM id when the request may be
// approved for node.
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
	return verdict{vmID: vm.ID}
}

// parseRequest checks everything that does not need the listing.
func parseRequest(csr *certv1.CertificateSigningRequest, node string) (*x509.CertificateRequest, verdict) {
	bad := func(reason, detail string) (*x509.CertificateRequest, verdict) {
		return nil, verdict{reason: reason, detail: detail}
	}
	block, _ := pem.Decode(csr.Spec.Request)
	if block == nil || block.Type != "CERTIFICATE REQUEST" {
		return bad(ReasonInvalidRequest, "no PEM CERTIFICATE REQUEST")
	}
	req, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return bad(ReasonInvalidRequest, err.Error())
	}
	if err := req.CheckSignature(); err != nil {
		return bad(ReasonInvalidRequest, err.Error())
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

// approve adds the Approved condition and reports whether to retry.
func (a *Approver) approve(ctx context.Context, csr *certv1.CertificateSigningRequest, node string, vmID int) bool {
	cp := csr.DeepCopy()
	cp.Status.Conditions = append(cp.Status.Conditions, certv1.CertificateSigningRequestCondition{
		Type: certv1.CertificateApproved, Status: corev1.ConditionTrue,
		Reason:         approveReason,
		Message:        fmt.Sprintf("IP SANs belong to OpenNebula VM %d named %s", vmID, node),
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
		a.m.Approved.Inc()
		a.log.Info("csr approved", "csr", csr.Name, "node", node, "vmid", vmID)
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
		return true
	}
	a.markDone(csr.UID)
	if conflict {
		// A transient failure was counted above; a conflict was not.
		a.m.Errors.Inc()
	}
	a.log.Info("csr approval gave up", "csr", csr.Name, "node", node)
	return false
}

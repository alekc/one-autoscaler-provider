// Package nodegc deletes the Node objects of pool VMs that no longer exist.
// Without a cloud-controller-manager nothing else removes them.
package nodegc

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/alekc/one-autoscaler-provider/internal/provider"
)

// missesToDelete is how many fresh listings in a row must lack the VM.
const missesToDelete = 2

// Lister counts, inside the provider's listing path, how many successful
// listings in a row lacked each watched VM (provider.Server).
type Lister interface {
	Watch(ids []int)
	Misses() (seq uint64, at time.Time, misses map[int]int)
	ResetMisses()
}

// Config selects the Nodes the collector may delete and when.
type Config struct {
	Prefix string // Node name prefix, the VM name prefix
	// NotReady is how long the Ready condition must have been non-True.
	NotReady time.Duration
	// MaxListingAge makes an older listing stale: nothing is deleted and
	// every count is reset.
	MaxListingAge time.Duration
	CallTimeout   time.Duration
}

// Validate rejects a config the collector cannot run with.
func (c Config) Validate() error {
	var errs []error
	if c.Prefix == "" {
		errs = append(errs, errors.New("node gc: name prefix is required"))
	}
	if c.NotReady <= 0 || c.MaxListingAge <= 0 || c.CallTimeout <= 0 {
		errs = append(errs, errors.New("node gc: durations must be > 0"))
	}
	return errors.Join(errs...)
}

// Metrics holds the collector's Prometheus collectors.
type Metrics struct {
	Deleted    prometheus.Counter
	Errors     prometheus.Counter
	Candidates prometheus.Gauge
}

// NewMetrics creates the collectors and registers them when reg is not nil.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Deleted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "one_autoscaler_node_gc_deleted_total",
			Help: "Pool Nodes deleted because their VM is gone."}),
		Errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "one_autoscaler_node_gc_errors_total",
			Help: "Failed Node list or delete calls of the Node GC."}),
		Candidates: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "one_autoscaler_node_gc_candidates",
			Help: "Pool Nodes whose VM was missing from the last successful listing."}),
	}
	if reg != nil {
		reg.MustRegister(m.Deleted, m.Errors, m.Candidates)
	}
	return m
}

// Collector deletes pool Nodes whose VM is gone. Run it in one goroutine.
type Collector struct {
	cfg   Config
	nodes typedcorev1.NodeInterface
	vms   Lister
	log   *slog.Logger
	m     *Metrics
	now   func() time.Time
}

// New builds a collector.
func New(cfg Config, nodes typedcorev1.NodeInterface, vms Lister, log *slog.Logger, m *Metrics) (*Collector, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if log == nil {
		log = slog.Default()
	}
	if m == nil {
		m = NewMetrics(nil)
	}
	return &Collector{cfg: cfg, nodes: nodes, vms: vms, log: log, m: m,
		now: time.Now}, nil
}

// Run calls Once every interval until ctx is done.
func (c *Collector) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := c.Once(ctx); err != nil {
				c.log.Warn("node gc pass failed", "err", err)
			}
		}
	}
}

type candidate struct {
	node corev1.Node
	vmid int
}

// Once runs one pass: list Nodes, watch their VM ids, and delete the Nodes
// whose VM qualifies as gone.
func (c *Collector) Once(ctx context.Context) error {
	cctx, cancel := context.WithTimeout(ctx, c.cfg.CallTimeout)
	list, err := c.nodes.List(cctx, metav1.ListOptions{})
	cancel()
	if err != nil {
		c.m.Errors.Inc()
		return err
	}
	var cands []candidate
	var ids []int
	for _, n := range list.Items {
		if !strings.HasPrefix(n.Name, c.cfg.Prefix) {
			continue
		}
		id, ok := provider.ParseProviderID(n.Spec.ProviderID)
		if !ok {
			continue
		}
		cands = append(cands, candidate{node: n, vmid: id})
		ids = append(ids, id)
	}
	c.vms.Watch(ids)
	misses, ok := c.fresh()
	if !ok {
		c.m.Candidates.Set(0)
		return nil
	}
	missing := 0
	for _, cd := range cands {
		if misses[cd.vmid] > 0 {
			missing++
		}
	}
	c.m.Candidates.Set(float64(missing))

	var errs []error
	for _, cd := range cands {
		if misses[cd.vmid] < missesToDelete || !c.notReadyLongEnough(cd.node, c.now()) {
			continue
		}
		// The listing may have moved on since: check it again right before.
		again, ok := c.fresh()
		if !ok || again[cd.vmid] < missesToDelete {
			c.log.Info("vm no longer counts as gone, node kept",
				"node", cd.node.Name, "vmid", cd.vmid)
			continue
		}
		if err := c.delete(ctx, cd); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// fresh returns the miss counts, or false when there is no listing yet or
// the last one is stale; a stale one also resets every count.
func (c *Collector) fresh() (map[int]int, bool) {
	seq, at, misses := c.vms.Misses()
	if seq == 0 {
		return nil, false
	}
	if c.now().Sub(at) > c.cfg.MaxListingAge {
		c.vms.ResetMisses()
		return nil, false
	}
	return misses, true
}

// notReadyLongEnough reports a Ready condition that is not True and has not
// changed for cfg.NotReady. A Node without one never qualifies.
func (c *Collector) notReadyLongEnough(n corev1.Node, now time.Time) bool {
	for _, cond := range n.Status.Conditions {
		if cond.Type != corev1.NodeReady {
			continue
		}
		if cond.Status == corev1.ConditionTrue || cond.LastTransitionTime.IsZero() {
			return false
		}
		return now.Sub(cond.LastTransitionTime.Time) >= c.cfg.NotReady
	}
	return false
}

// delete removes the Node only if it is unchanged since it was listed.
func (c *Collector) delete(ctx context.Context, cd candidate) error {
	uid, rv := cd.node.UID, cd.node.ResourceVersion
	cctx, cancel := context.WithTimeout(ctx, c.cfg.CallTimeout)
	defer cancel()
	err := c.nodes.Delete(cctx, cd.node.Name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv},
	})
	switch {
	case err == nil:
		c.m.Deleted.Inc()
		c.log.Info("deleted node of a gone vm", "node", cd.node.Name, "vmid", cd.vmid)
		return nil
	case apierrors.IsNotFound(err):
		return nil
	case apierrors.IsConflict(err):
		c.log.Info("node changed since it was listed, not deleted",
			"node", cd.node.Name, "vmid", cd.vmid)
		return nil
	}
	c.m.Errors.Inc()
	return err
}

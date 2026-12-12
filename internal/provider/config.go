// Package provider implements the cluster-autoscaler externalgrpc service
// for one OpenNebula-backed node group.
package provider

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/alekc/one-autoscaler-provider/internal/bootstrap"
	"github.com/alekc/one-autoscaler-provider/internal/talosapi"
	"github.com/alekc/one-autoscaler-provider/internal/userdata"
)

// How a new VM gets its Talos worker config.
const (
	// DeliveryUserData puts the config in the VM's USER_DATA (the default).
	DeliveryUserData = "user-data"
	// DeliveryTalosAPI pushes the config to the Talos maintenance API of the
	// running VM, so OpenNebula never holds it.
	DeliveryTalosAPI = "talos-api"
)

// joinMargin is the time kept after the push timeout for a pushed VM to
// join before the provision error window ends.
const joinMargin = 3 * time.Minute

// Maintenance probes and configures a Talos node (talosapi.Client).
type Maintenance interface {
	Probe(ctx context.Context, ip netip.Addr) (talosapi.Class, error)
	Apply(ctx context.Context, ip netip.Addr, config []byte) error
}

// NodeLister returns the VM ids of the Nodes the cluster has, read from
// Spec.ProviderID. An error means the list is unknown, never empty.
type NodeLister interface {
	ProviderIDs(ctx context.Context) (map[int]bool, error)
}

// TokenMinter creates the bootstrap token of one VM.
type TokenMinter interface {
	Mint(ctx context.Context, vmID int, vmName string) (bootstrap.Token, error)
}

var (
	dns1123   = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	prefixRe  = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*)$`)
	labelKeyV = regexp.MustCompile(`^[A-Za-z0-9._/-]+$`)
)

// suffixLen is the length of the random part of a VM name.
const suffixLen = 6

// Config describes the node group and the VMs it creates.
type Config struct {
	GroupID   string
	PoolLabel string // key of the pool label and taint, e.g. "example.com/pool"
	Pool      string // value of the pool label and taint
	// PoolTaintEffect is the effect of the pool taint on the template node:
	// NoSchedule (the default, also when empty) or PreferNoSchedule.
	PoolTaintEffect string
	Min             int
	Max             int
	Prefix          string // VM name prefix, e.g. "pool-a-"

	CPU        int // OpenNebula CPU reservation
	VCPU       int // Guest vCPUs; zero uses CPU
	MemoryMB   int
	DiskImage  int
	DiskSizeMB int
	SystemDS   int
	VNet       int
	VMGroup    int // 0 means no VM group
	VMRole     string

	WorkerConfig []byte // Talos worker machine config, multi-document
	// KeepOnHold leaves a new VM on HOLD after its CONTEXT update, so the
	// CONTEXT can be inspected before anything boots.
	KeepOnHold bool
	// Delivery is DeliveryUserData (or empty) or DeliveryTalosAPI.
	Delivery string
	// PushTimeout bounds how long after a VM starts its config may still be
	// pending (DeliveryTalosAPI).
	PushTimeout time.Duration
	// Maintenance and Nodes are required for DeliveryTalosAPI.
	Maintenance Maintenance
	Nodes       NodeLister
	// Tokens, when set, mints a bootstrap token for each new VM and puts it
	// in cluster.token. Nil leaves cluster.token as the worker config has it.
	Tokens TokenMinter

	// Template node shown to cluster-autoscaler.
	NodeCPU     string
	NodeMemory  string
	NodePods    int
	ExtraLabels map[string]string

	PlacementTimeout time.Duration
	// ProvisionErrorWindow is how long after creation a failure state
	// still counts as a failed provision. Match cluster-autoscaler's
	// max-node-provision-time.
	ProvisionErrorWindow time.Duration
	StaleBound           time.Duration
	CallTimeout          time.Duration
	// RefreshRPCTimeout bounds the listing done inside the Refresh RPC.
	RefreshRPCTimeout time.Duration
}

// reservedKey reports a label key in the kubernetes.io or k8s.io namespaces
// (subdomains such as node-role.kubernetes.io included) or one the template
// node sets itself.
func reservedKey(key string) bool {
	if _, ok := fixedLabels[key]; ok {
		return true
	}
	p, _, ok := strings.Cut(key, "/")
	if !ok {
		return false
	}
	for _, d := range []string{"kubernetes.io", "k8s.io"} {
		if p == d || strings.HasSuffix(p, "."+d) {
			return true
		}
	}
	return false
}

// maxRefreshRPCTimeout is cluster-autoscaler's default grpc_timeout.
const maxRefreshRPCTimeout = 5 * time.Second

// talosAPI reports delivery by push to the Talos maintenance API.
func (c *Config) talosAPI() bool { return c.Delivery == DeliveryTalosAPI }

// Validate rejects a config with a missing identity value or a bad range.
func (c *Config) Validate() error {
	var errs []error
	bad := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	if !dns1123.MatchString(c.GroupID) {
		bad("group id %q must be a DNS-1123 label", c.GroupID)
	}
	if msgs := validation.IsQualifiedName(c.PoolLabel); len(msgs) > 0 {
		bad("pool label %q is not a qualified label key: %s", c.PoolLabel,
			strings.Join(msgs, "; "))
	} else if reservedKey(c.PoolLabel) {
		bad("pool label %q is in a reserved kubernetes.io or k8s.io namespace",
			c.PoolLabel)
	}
	if _, ok := c.ExtraLabels[c.PoolLabel]; ok && c.PoolLabel != "" {
		bad("node labels must not set the pool label %q", c.PoolLabel)
	}
	if c.Pool == "" {
		bad("pool is required")
	} else if msgs := validation.IsValidLabelValue(c.Pool); len(msgs) > 0 {
		bad("pool %q is not a valid label value: %s", c.Pool, strings.Join(msgs, "; "))
	}
	switch corev1.TaintEffect(c.PoolTaintEffect) {
	case "", corev1.TaintEffectNoSchedule, corev1.TaintEffectPreferNoSchedule:
	default:
		bad("pool taint effect %q must be NoSchedule or PreferNoSchedule", c.PoolTaintEffect)
	}
	if c.Min < 0 || c.Max < 1 || c.Min > c.Max {
		bad("need 0 <= min <= max and max >= 1, got min=%d max=%d", c.Min, c.Max)
	}
	if !prefixRe.MatchString(c.Prefix) || len(c.Prefix)+suffixLen > 63 {
		bad("name prefix %q must be lowercase RFC-1123 and at most %d chars",
			c.Prefix, 63-suffixLen)
	}
	if c.CPU <= 0 {
		bad("cpu must be a positive whole number")
	}
	if c.VCPU < 0 {
		bad("vcpu must be a non-negative whole number")
	}
	if c.MemoryMB <= 0 {
		bad("memory must be > 0")
	}
	if c.DiskImage <= 0 {
		bad("disk image id is required")
	}
	if c.DiskSizeMB < 0 {
		bad("disk size must be >= 0")
	}
	if c.SystemDS <= 0 {
		bad("system datastore id is required")
	}
	if c.VNet <= 0 {
		bad("vnet id is required")
	}
	if c.VMGroup < 0 || (c.VMGroup > 0) != (c.VMRole != "") {
		bad("vm group id and role must be set together")
	}
	if len(c.WorkerConfig) == 0 {
		bad("worker config is empty")
	} else if _, err := userdata.Patch(c.WorkerConfig, "one://1", ""); err != nil {
		bad("worker config: %v", err)
	}
	if c.Tokens != nil && len(c.WorkerConfig) > 0 {
		if _, err := userdata.Patch(c.WorkerConfig, "one://1", "abcdef.0123456789abcdef"); err != nil {
			bad("worker config cannot take a token: %v", err)
		}
	}
	if c.NodeCPU == "" || c.NodeMemory == "" || c.NodePods <= 0 {
		bad("template node cpu, memory and pods are required")
	}
	for k := range c.ExtraLabels {
		if !labelKeyV.MatchString(k) {
			bad("label key %q is not valid", k)
		}
	}
	if c.PlacementTimeout <= 0 || c.StaleBound <= 0 || c.CallTimeout <= 0 ||
		c.ProvisionErrorWindow <= 0 || c.RefreshRPCTimeout <= 0 {
		bad("timeouts must be > 0")
	}
	if c.PlacementTimeout > 0 && c.ProvisionErrorWindow > 0 &&
		c.PlacementTimeout >= c.ProvisionErrorWindow {
		bad("placement timeout %s must be shorter than the provision error window %s",
			c.PlacementTimeout, c.ProvisionErrorWindow)
	}
	if c.RefreshRPCTimeout >= maxRefreshRPCTimeout {
		bad("refresh rpc timeout %s must be under %s", c.RefreshRPCTimeout,
			maxRefreshRPCTimeout)
	}
	switch c.Delivery {
	case "", DeliveryUserData:
	case DeliveryTalosAPI:
		c.validatePush(bad)
	default:
		bad("worker config delivery %q must be %q or %q", c.Delivery,
			DeliveryUserData, DeliveryTalosAPI)
	}
	if len(errs) == 0 {
		if _, err := c.templateNode(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// validatePush checks the timeouts pushing the config needs.
func (c *Config) validatePush(bad func(string, ...any)) {
	if c.PushTimeout <= 0 {
		bad("config push timeout must be > 0")
		return
	}
	if c.PlacementTimeout > 0 && c.ProvisionErrorWindow > 0 &&
		c.PlacementTimeout+c.PushTimeout+joinMargin > c.ProvisionErrorWindow {
		bad("placement timeout %s + config push timeout %s + join margin %s "+
			"must not exceed the provision error window %s",
			c.PlacementTimeout, c.PushTimeout, joinMargin, c.ProvisionErrorWindow)
	}
}

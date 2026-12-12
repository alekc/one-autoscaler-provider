package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/alekc/one-autoscaler-provider/internal/csrapprove"
	"github.com/alekc/one-autoscaler-provider/internal/nodegc"
	"github.com/alekc/one-autoscaler-provider/internal/provider"
	"github.com/alekc/one-autoscaler-provider/internal/serve"
	"github.com/alekc/one-autoscaler-provider/internal/userdata"
)

const (
	minTokenTTL = time.Minute
	// maxTokenTTL leaves room for clock skew under an admission policy that
	// caps expiry at one hour after creation.
	maxTokenTTL = 55 * time.Minute
	// sharedNodeGroup is the usual node token group, bound to auto-approval.
	sharedNodeGroup = "system:bootstrappers:nodes"
)

var groupRe = regexp.MustCompile(`^system:bootstrappers:[a-z0-9:-]{0,255}[a-z0-9]$`)

// settings is everything the command line and environment provide.
type settings struct {
	Listen        string
	MetricsListen string
	Endpoint      string
	AuthFile      string
	TLS           serve.TLS
	Group         provider.Config
	NodeGC        bool
	NodeGCConfig  nodegc.Config
	// CSRApprove approves the kubelet serving CSRs of pool Nodes.
	CSRApprove bool
	// CSRApproveClient approves the node client CSRs of minted tokens.
	CSRApproveClient bool
	CSRApproveConfig csrapprove.Config
	// BootstrapTTL is the lifetime of a per-VM bootstrap token; 0 disables
	// minting.
	BootstrapTTL    time.Duration
	BootstrapGroups []string
}

// needsKube reports whether any enabled feature calls the Kubernetes API.
func (s *settings) needsKube() bool {
	return s.NodeGC || s.BootstrapTTL > 0 || s.CSRApprove || s.CSRApproveClient ||
		s.Group.Delivery == provider.DeliveryTalosAPI
}

// flagSet registers flags whose defaults come from ONE_AUTOSCALER_<NAME>
// (name upper-cased, dashes to underscores). Parse errors from the
// environment are collected and reported together.
type flagSet struct {
	fs   *flag.FlagSet
	env  func(string) string
	errs []error
}

func (f *flagSet) key(name string) string {
	return "ONE_AUTOSCALER_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
}

func (f *flagSet) str(name, def, usage string) *string {
	if v := f.env(f.key(name)); v != "" {
		def = v
	}
	return f.fs.String(name, def, usage+" (env "+f.key(name)+")")
}

func (f *flagSet) int(name string, def int, usage string) *int {
	if v := f.env(f.key(name)); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			f.errs = append(f.errs, fmt.Errorf("%s: %w", f.key(name), err))
		} else {
			def = n
		}
	}
	return f.fs.Int(name, def, usage+" (env "+f.key(name)+")")
}

func (f *flagSet) boolean(name string, def bool, usage string) *bool {
	if v := f.env(f.key(name)); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			f.errs = append(f.errs, fmt.Errorf("%s: %w", f.key(name), err))
		} else {
			def = b
		}
	}
	return f.fs.Bool(name, def, usage+" (env "+f.key(name)+")")
}

func (f *flagSet) dur(name string, def time.Duration, usage string) *time.Duration {
	if v := f.env(f.key(name)); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			f.errs = append(f.errs, fmt.Errorf("%s: %w", f.key(name), err))
		} else {
			def = d
		}
	}
	return f.fs.Duration(name, def, usage+" (env "+f.key(name)+")")
}

// parseLabels reads "k=v,k2=v2".
func parseLabels(s string) (map[string]string, error) {
	out := map[string]string{}
	if s == "" {
		return out, nil
	}
	for _, kv := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" {
			return nil, fmt.Errorf("label %q is not key=value", kv)
		}
		out[k] = v
	}
	return out, nil
}

// parseSettings reads flags and environment, reads the worker config file
// and validates everything once. Identity values have no defaults.
func parseSettings(args []string, env func(string) string, readFile func(string) ([]byte, error)) (*settings, error) {
	f := &flagSet{fs: flag.NewFlagSet("one-autoscaler-provider", flag.ContinueOnError), env: env}
	s := &settings{}
	listen := f.str("listen", ":8086", "gRPC listen address")
	metrics := f.str("metrics-listen", ":8080", "metrics and health listen address")
	endpoint := f.str("xmlrpc-endpoint", "", "OpenNebula XML-RPC endpoint")
	authFile := f.str("auth-file", "", "file holding user:password")
	group := f.str("node-group-id", "", "node group id")
	minSize := f.int("min-size", 0, "node group minimum size")
	maxSize := f.int("max-size", 0, "node group maximum size")
	poolLabel := f.str("pool-label", "", "label and taint key of the pool, e.g. example.com/pool")
	pool := f.str("pool", "", "pool name for the node label and taint")
	taintEffect := f.str("pool-taint-effect", "NoSchedule",
		"effect of the pool taint on the template node: NoSchedule or PreferNoSchedule")
	prefix := f.str("name-prefix", "", "VM name prefix (membership rule)")
	cpu := f.int("cpu", 0, "OpenNebula CPU reservation of each VM (whole number)")
	vcpu := f.int("vcpu", 0, "guest vCPUs of each VM (0 uses --cpu)")
	mem := f.int("memory-mb", 0, "memory of each VM in MB")
	image := f.int("disk-image-id", 0, "image id of the system disk")
	diskSize := f.int("disk-size-mb", 0, "system disk size in MB (0 keeps the image size)")
	sysDS := f.int("system-ds-id", 0, "system datastore id")
	vnet := f.int("vnet-id", 0, "reservation virtual network id")
	vmGroup := f.int("vm-group-id", 0, "VM group id (optional)")
	vmRole := f.str("vm-group-role", "", "VM group role (with --vm-group-id)")
	workerCfg := f.str("worker-config-file", "", "Talos worker machine config")
	delivery := f.str("worker-config-delivery", provider.DeliveryUserData,
		"how a new VM gets its worker config: user-data (OpenNebula USER_DATA) or "+
			"talos-api (pushed to the Talos maintenance API once the VM runs)")
	pushTimeout := f.dur("config-push-timeout", 5*time.Minute,
		"talos-api: time after a VM starts before a VM without its config is terminated")
	release := f.boolean("release", true,
		"release new VMs from HOLD after the CONTEXT update (false leaves them on HOLD)")
	placement := f.dur("placement-timeout", 5*time.Minute, "PENDING time before a VM is reported failed")
	errWindow := f.dur("provision-error-window", 15*time.Minute,
		"age up to which a failure state counts as a failed provision "+
			"(match cluster-autoscaler max-node-provision-time)")
	stale := f.dur("refresh-staleness", 2*time.Minute, "how long a failed refresh is tolerated")
	callTimeout := f.dur("call-timeout", 30*time.Second, "timeout of one OpenNebula call")
	refreshRPC := f.dur("refresh-rpc-timeout", 3*time.Second,
		"listing budget inside the Refresh RPC (must be under 5s)")
	nodeCPU := f.str("node-cpu", "4", "template node CPU capacity")
	nodeMem := f.str("node-memory", "16Gi", "template node memory capacity")
	nodePods := f.int("node-pods", 110, "template node pod capacity")
	labels := f.str("node-labels", "", "extra template node labels, k=v,k=v")
	cert := f.str("tls-cert", "", "server certificate (enables mTLS)")
	key := f.str("tls-key", "", "server key")
	clientCA := f.str("tls-client-ca", "", "CA bundle for client certificates")
	nodeGC := f.boolean("node-gc", false,
		"delete pool Nodes whose VM is gone (needs in-cluster nodes get/list/delete)")
	gcNotReady := f.dur("node-gc-notready", 10*time.Minute,
		"how long a pool Node must be NotReady before the Node GC may delete it")
	csrApprove := f.boolean("csr-approve", false,
		"approve kubelet serving CSRs of pool Nodes whose IP SANs are the VM's NIC IPs "+
			"(needs in-cluster CSR get/list/watch and approval)")
	csrApproveClient := f.boolean("csr-approve-client", false,
		"approve node client CSRs made with a bootstrap token this process minted, "+
			"for that token's VM name only (needs --bootstrap-token-ttl, in-cluster CSR "+
			"get/list/watch and approval)")
	tokenTTL := f.dur("bootstrap-token-ttl", 0,
		"lifetime of a per-VM bootstrap token, 1m to 55m; 0 disables minting")
	tokenGroups := f.str("bootstrap-token-groups", sharedNodeGroup,
		"auth-extra-groups of each bootstrap token, comma separated")
	if err := f.fs.Parse(args); err != nil {
		return nil, err
	}
	errs := f.errs
	need := func(name, v string) {
		if v == "" {
			errs = append(errs, fmt.Errorf("--%s (env %s) is required", name, f.key(name)))
		}
	}
	need("xmlrpc-endpoint", *endpoint)
	need("auth-file", *authFile)
	need("worker-config-file", *workerCfg)

	extra, err := parseLabels(*labels)
	if err != nil {
		errs = append(errs, err)
	}
	var wc []byte
	if *workerCfg != "" {
		if wc, err = readFile(*workerCfg); err != nil {
			errs = append(errs, fmt.Errorf("worker config: %w", err))
		}
	}
	s.Listen, s.MetricsListen = *listen, *metrics
	s.Endpoint, s.AuthFile = *endpoint, *authFile
	s.TLS = serve.TLS{Cert: *cert, Key: *key, ClientCA: *clientCA}
	if err := s.TLS.Validate(); err != nil {
		errs = append(errs, err)
	}
	s.Group = provider.Config{
		GroupID: *group, PoolLabel: *poolLabel, Pool: *pool, PoolTaintEffect: *taintEffect,
		Min: *minSize, Max: *maxSize, Prefix: *prefix,
		CPU: *cpu, VCPU: *vcpu, MemoryMB: *mem, DiskImage: *image, DiskSizeMB: *diskSize,
		SystemDS: *sysDS, VNet: *vnet, VMGroup: *vmGroup, VMRole: *vmRole,
		WorkerConfig: wc, KeepOnHold: !*release, NodeCPU: *nodeCPU, NodeMemory: *nodeMem, NodePods: *nodePods,
		ExtraLabels: extra, PlacementTimeout: *placement, StaleBound: *stale,
		CallTimeout: *callTimeout, ProvisionErrorWindow: *errWindow,
		RefreshRPCTimeout: *refreshRPC,
		Delivery:          *delivery, PushTimeout: *pushTimeout,
	}
	if err := s.Group.Validate(); err != nil {
		errs = append(errs, err)
	}
	s.NodeGC = *nodeGC
	s.NodeGCConfig = nodegc.Config{
		Prefix: *prefix, NotReady: *gcNotReady, MaxListingAge: *stale,
		CallTimeout: *callTimeout,
	}
	if s.NodeGC {
		if err := s.NodeGCConfig.Validate(); err != nil {
			errs = append(errs, err)
		}
	}
	s.BootstrapTTL = *tokenTTL
	errs = append(errs, validateBootstrap(s, *tokenGroups, wc)...)
	s.CSRApprove, s.CSRApproveClient = *csrApprove, *csrApproveClient
	s.CSRApproveConfig = csrapprove.Config{Prefix: *prefix, CallTimeout: *callTimeout,
		Serving: s.CSRApprove, Client: s.CSRApproveClient, TokenGroups: s.BootstrapGroups}
	if s.CSRApprove || s.CSRApproveClient {
		if err := s.CSRApproveConfig.Validate(); err != nil {
			errs = append(errs, err)
		}
	}
	if s.CSRApproveClient && s.BootstrapTTL <= 0 {
		// The registry of approvable tokens is filled by minting.
		errs = append(errs, errors.New("--csr-approve-client needs per-VM bootstrap "+
			"tokens: set --bootstrap-token-ttl"))
	}
	if s.CSRApproveClient && slices.Contains(s.BootstrapGroups, sharedNodeGroup) {
		errs = append(errs, fmt.Errorf("--csr-approve-client needs --bootstrap-token-groups "+
			"without %s: clusters auto-approve that group's client CSRs for any node name",
			sharedNodeGroup))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return s, nil
}

// validateBootstrap checks the bootstrap token flags. With minting off, the
// worker config must carry its own cluster.token.
func validateBootstrap(s *settings, groups string, workerCfg []byte) []error {
	var errs []error
	ttl := s.BootstrapTTL
	if ttl != 0 && (ttl < minTokenTTL || ttl > maxTokenTTL) {
		errs = append(errs, fmt.Errorf(
			"--bootstrap-token-ttl %s must be 0 or between %s and %s", ttl, minTokenTTL, maxTokenTTL))
	}
	if ttl != 0 && s.Group.Delivery == provider.DeliveryTalosAPI {
		if floor := provider.MinPushTokenTTL(s.Group.CallTimeout); ttl < floor {
			errs = append(errs, fmt.Errorf(
				"--bootstrap-token-ttl %s is too short for --call-timeout %s with talos-api: "+
					"at least %s is needed", ttl, s.Group.CallTimeout, floor))
		}
	}
	for _, g := range strings.Split(groups, ",") {
		if !groupRe.MatchString(g) {
			errs = append(errs, fmt.Errorf(
				"--bootstrap-token-groups: %q must match %s", g, groupRe))
			continue
		}
		s.BootstrapGroups = append(s.BootstrapGroups, g)
	}
	if ttl > 0 && len(workerCfg) > 0 {
		if _, err := userdata.Patch(workerCfg, "one://1", "abcdef.0123456789abcdef"); err != nil {
			errs = append(errs, fmt.Errorf("worker config cannot take a token: %w", err))
		}
	}
	if ttl == 0 && len(workerCfg) > 0 {
		// A parse error is reported by the group config check already.
		if ok, err := userdata.HasClusterToken(workerCfg); err == nil && !ok {
			errs = append(errs, errors.New("worker config has no cluster.token: "+
				"set one, or enable per-VM tokens with --bootstrap-token-ttl"))
		}
	}
	return errs
}

// readAuth returns the "user:password" token from path.
func readAuth(path string) (string, error) {
	b, err := os.ReadFile(path) // #nosec G304 -- operator-supplied path
	if err != nil {
		return "", fmt.Errorf("read auth file: %w", err)
	}
	tok := strings.TrimSpace(string(b))
	if u, p, ok := strings.Cut(tok, ":"); !ok || u == "" || p == "" {
		return "", errors.New("auth file must hold user:password")
	}
	return tok, nil
}

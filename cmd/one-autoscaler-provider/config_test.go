package main

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func readOK(string) ([]byte, error) {
	return []byte("version: v1alpha1\nmachine:\n  type: worker\n" +
		"cluster:\n  token: abcdef.0123456789abcdef\n"), nil
}

func fullArgs() []string {
	return []string{
		"--xmlrpc-endpoint=https://one.example/RPC2", "--auth-file=/auth",
		"--worker-config-file=/worker.yaml", "--node-group-id=pool-a",
		"--pool-label=example.com/pool", "--pool=pool-a", "--min-size=0", "--max-size=5",
		"--name-prefix=pool-a-", "--cpu=4", "--memory-mb=16384",
		"--disk-image-id=11", "--system-ds-id=21", "--vnet-id=77",
	}
}

func noEnv(string) string { return "" }

func TestParseSettingsOK(t *testing.T) {
	s, err := parseSettings(fullArgs(), noEnv, readOK)
	if err != nil {
		t.Fatal(err)
	}
	if s.Group.VNet != 77 || s.Group.Max != 5 || s.Listen != ":8086" {
		t.Fatalf("unexpected settings: %+v", s)
	}
	if s.Group.ProvisionErrorWindow != 15*time.Minute ||
		s.Group.RefreshRPCTimeout != 3*time.Second || s.Group.KeepOnHold ||
		s.Group.PoolTaintEffect != "NoSchedule" {
		t.Fatalf("unexpected defaults: %+v", s.Group)
	}
	s, err = parseSettings(append(fullArgs(), "--pool-taint-effect=PreferNoSchedule"), noEnv, readOK)
	if err != nil || s.Group.PoolTaintEffect != "PreferNoSchedule" {
		t.Fatalf("pool taint effect: %v %+v", err, s)
	}
}

func TestParseSettingsNodeGC(t *testing.T) {
	s, err := parseSettings(fullArgs(), noEnv, readOK)
	if err != nil || s.NodeGC {
		t.Fatalf("node gc must be off by default: %v %+v", err, s)
	}
	s, err = parseSettings(append(fullArgs(), "--node-gc"), noEnv, readOK)
	if err != nil {
		t.Fatal(err)
	}
	c := s.NodeGCConfig
	if !s.NodeGC || c.NotReady != 10*time.Minute || c.Prefix != "pool-a-" ||
		c.MaxListingAge != 2*time.Minute {
		t.Fatalf("node gc settings: %+v", s)
	}
	if _, err := parseSettings(append(fullArgs(), "--node-gc", "--node-gc-notready=0s"),
		noEnv, readOK); err == nil {
		t.Fatal("zero not-ready time: want error")
	}
}

func TestParseSettingsVCPU(t *testing.T) {
	env := func(key string) string {
		if key == "ONE_AUTOSCALER_VCPU" {
			return "12"
		}
		return ""
	}
	s, err := parseSettings(fullArgs(), env, readOK)
	if err != nil || s.Group.VCPU != 12 {
		t.Fatalf("vCPU from environment: %v %+v", err, s)
	}
	s, err = parseSettings(append(fullArgs(), "--cpu=8", "--vcpu=16"), env, readOK)
	if err != nil || s.Group.CPU != 8 || s.Group.VCPU != 16 {
		t.Fatalf("CPU and vCPU from flags: %v %+v", err, s)
	}
	_, err = parseSettings(append(fullArgs(), "--vcpu=-1"), noEnv, readOK)
	if err == nil || !strings.Contains(err.Error(), "vcpu must be a non-negative whole number") {
		t.Fatalf("negative vCPU: want validation error, got %v", err)
	}
}

func TestParseSettingsCSRApprove(t *testing.T) {
	s, err := parseSettings(fullArgs(), noEnv, readOK)
	if err != nil || s.CSRApprove {
		t.Fatalf("csr approve must be off by default: %v %+v", err, s)
	}
	s, err = parseSettings(append(fullArgs(), "--csr-approve"), noEnv, readOK)
	if err != nil {
		t.Fatal(err)
	}
	c := s.CSRApproveConfig
	if !s.CSRApprove || c.Prefix != "pool-a-" || c.CallTimeout != 30*time.Second ||
		!c.Serving || c.Client || s.CSRApproveClient {
		t.Fatalf("csr approve settings: %+v", s)
	}
	env := func(k string) string {
		return map[string]string{"ONE_AUTOSCALER_CSR_APPROVE": "true"}[k]
	}
	if s, err = parseSettings(fullArgs(), env, readOK); err != nil || !s.CSRApprove {
		t.Fatalf("env ONE_AUTOSCALER_CSR_APPROVE=true: %v %+v", err, s)
	}
	bad := func(k string) string {
		return map[string]string{"ONE_AUTOSCALER_CSR_APPROVE": "sometimes"}[k]
	}
	if _, err := parseSettings(fullArgs(), bad, readOK); err == nil {
		t.Fatal("bad bool in env: want error")
	}
}

func TestParseSettingsCSRApproveClient(t *testing.T) {
	_, err := parseSettings(append(fullArgs(), "--csr-approve-client",
		"--bootstrap-token-groups=system:bootstrappers:one-autoscaler"), noEnv, readOK)
	if err == nil || !strings.Contains(err.Error(), "--bootstrap-token-ttl") {
		t.Fatalf("client approval without minting: want a ttl error, got %v", err)
	}
	for _, groups := range []string{"", "system:bootstrappers:one-autoscaler,system:bootstrappers:nodes"} {
		args := append(fullArgs(), "--csr-approve-client", "--bootstrap-token-ttl=20m")
		if groups != "" {
			args = append(args, "--bootstrap-token-groups="+groups)
		}
		_, err = parseSettings(args, noEnv, readOK)
		if err == nil || !strings.Contains(err.Error(), "system:bootstrappers:nodes") {
			t.Fatalf("groups %q: want a shared group error, got %v", groups, err)
		}
	}
	// Without client approval the shared group stays allowed.
	if _, err = parseSettings(append(fullArgs(), "--bootstrap-token-ttl=20m"), noEnv, readOK); err != nil {
		t.Fatal(err)
	}
	s, err := parseSettings(append(fullArgs(), "--csr-approve-client",
		"--bootstrap-token-ttl=20m", "--bootstrap-token-groups=system:bootstrappers:one-autoscaler"),
		noEnv, readOK)
	if err != nil {
		t.Fatal(err)
	}
	c := s.CSRApproveConfig
	if !s.CSRApproveClient || s.CSRApprove || !c.Client || c.Serving || !s.needsKube() ||
		len(c.TokenGroups) != 1 || c.TokenGroups[0] != "system:bootstrappers:one-autoscaler" {
		t.Fatalf("client approval settings: %+v", s)
	}
	env := func(k string) string {
		return map[string]string{"ONE_AUTOSCALER_CSR_APPROVE_CLIENT": "true",
			"ONE_AUTOSCALER_BOOTSTRAP_TOKEN_TTL":    "20m",
			"ONE_AUTOSCALER_BOOTSTRAP_TOKEN_GROUPS": "system:bootstrappers:one-autoscaler"}[k]
	}
	if s, err = parseSettings(fullArgs(), env, readOK); err != nil || !s.CSRApproveClient {
		t.Fatalf("env ONE_AUTOSCALER_CSR_APPROVE_CLIENT=true: %v %+v", err, s)
	}
}

func TestParseSettingsRelease(t *testing.T) {
	s, err := parseSettings(append(fullArgs(), "--release=false"), noEnv, readOK)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Group.KeepOnHold {
		t.Fatal("--release=false must keep new VMs on HOLD")
	}
	s, err = parseSettings(fullArgs(),
		func(k string) string { return map[string]string{"ONE_AUTOSCALER_RELEASE": "false"}[k] },
		readOK)
	if err != nil || !s.Group.KeepOnHold {
		t.Fatalf("env ONE_AUTOSCALER_RELEASE=false: %v %+v", err, s)
	}
	if _, err := parseSettings(fullArgs(),
		func(k string) string { return map[string]string{"ONE_AUTOSCALER_RELEASE": "maybe"}[k] },
		readOK); err == nil {
		t.Fatal("bad bool in env: want error")
	}
}

func TestParseSettingsEnvFallback(t *testing.T) {
	env := map[string]string{
		"ONE_AUTOSCALER_VNET_ID": "9", "ONE_AUTOSCALER_NODE_LABELS": "a=b,c=d",
	}
	args := []string{}
	for _, a := range fullArgs() {
		if !strings.HasPrefix(a, "--vnet-id") {
			args = append(args, a)
		}
	}
	s, err := parseSettings(append(args, "--node-labels=x=y"),
		func(k string) string { return env[k] }, readOK)
	if err != nil {
		t.Fatal(err)
	}
	if s.Group.VNet != 9 {
		t.Fatalf("vnet = %d, want 9 from env", s.Group.VNet)
	}
	if s.Group.ExtraLabels["x"] != "y" || len(s.Group.ExtraLabels) != 1 {
		t.Fatalf("flag must win over env: %v", s.Group.ExtraLabels)
	}
}

func TestParseSettingsRejectsMissingIdentityValues(t *testing.T) {
	for _, drop := range []string{
		"--vnet-id", "--disk-image-id", "--name-prefix", "--system-ds-id",
		"--xmlrpc-endpoint", "--auth-file", "--worker-config-file",
		"--node-group-id", "--max-size", "--cpu", "--memory-mb", "--pool",
		"--pool-label",
	} {
		var args []string
		for _, a := range fullArgs() {
			if !strings.HasPrefix(a, drop+"=") {
				args = append(args, a)
			}
		}
		if _, err := parseSettings(args, noEnv, readOK); err == nil {
			t.Errorf("without %s: want error", drop)
		}
	}
}

func TestParseSettingsReportsPoolLabelWithOtherErrors(t *testing.T) {
	var args []string
	for _, a := range fullArgs() {
		if !strings.HasPrefix(a, "--pool-label=") && !strings.HasPrefix(a, "--vnet-id=") {
			args = append(args, a)
		}
	}
	_, err := parseSettings(args, noEnv, readOK)
	if err == nil || !strings.Contains(err.Error(), "pool label") ||
		!strings.Contains(err.Error(), "vnet") {
		t.Fatalf("want both the pool label and the vnet reported, got %v", err)
	}
}

func TestParseSettingsRejectsBadInput(t *testing.T) {
	bad := func(env map[string]string, args ...string) {
		t.Helper()
		_, err := parseSettings(append(fullArgs(), args...),
			func(k string) string { return env[k] }, readOK)
		if err == nil {
			t.Errorf("args %v env %v: want error", args, env)
		}
	}
	bad(nil, "--tls-cert=/c")
	bad(nil, "--node-labels=novalue")
	bad(map[string]string{"ONE_AUTOSCALER_MIN_SIZE": "x"})
	bad(nil, "--vm-group-id=3")
	bad(nil, "--cpu=1.5")
	bad(nil, "--cpu=0")
	bad(nil, "--refresh-rpc-timeout=5s")
	bad(nil, "--provision-error-window=5m")
	bad(nil, "--pool-label=-bad/key")
	bad(nil, "--pool-label=a/b/c")
	bad(nil, "--pool=not a value")
	bad(nil, "--pool-label=node-role.kubernetes.io/worker")
	bad(nil, "--pool-label=k8s.io/pool")
	bad(nil, "--pool-taint-effect=NoExecute")
	bad(nil, "--node-labels=example.com/pool=other")
	bad(map[string]string{"ONE_AUTOSCALER_PROVISION_ERROR_WINDOW": "soon"})
	if _, err := parseSettings(fullArgs(), noEnv,
		func(string) ([]byte, error) { return nil, errors.New("nope") }); err == nil {
		t.Error("unreadable worker config: want error")
	}
	if _, err := parseSettings(fullArgs(), noEnv, func(string) ([]byte, error) {
		return []byte("apiVersion: v1alpha1\nkind: HostnameConfig\n"), nil
	}); err == nil {
		t.Error("worker config without a v1alpha1 document: want error at startup")
	}
}

func readNoToken(string) ([]byte, error) {
	return []byte("version: v1alpha1\nmachine:\n  type: worker\n"), nil
}

func TestParseSettingsBootstrapDefaults(t *testing.T) {
	s, err := parseSettings(fullArgs(), noEnv, readOK)
	if err != nil {
		t.Fatal(err)
	}
	if s.BootstrapTTL != 0 || len(s.BootstrapGroups) != 1 ||
		s.BootstrapGroups[0] != "system:bootstrappers:nodes" {
		t.Fatalf("defaults: %v %v", s.BootstrapTTL, s.BootstrapGroups)
	}
}

func TestParseSettingsBootstrapTTL(t *testing.T) {
	for ttl, ok := range map[string]bool{
		"0": true, "59s": false, "1m": true, "20m": true, "55m": true, "56m": false, "1h": false,
		"61m": false, "2h": false, "-5m": false,
	} {
		_, err := parseSettings(append(fullArgs(), "--bootstrap-token-ttl="+ttl), noEnv, readOK)
		if (err == nil) != ok {
			t.Errorf("ttl %s: err = %v, want ok = %v", ttl, err, ok)
		}
	}
	env := func(k string) string {
		if k == "ONE_AUTOSCALER_BOOTSTRAP_TOKEN_TTL" {
			return "15m"
		}
		return ""
	}
	s, err := parseSettings(fullArgs(), env, readNoToken)
	if err != nil || s.BootstrapTTL != 15*time.Minute {
		t.Fatalf("env ttl: %v %+v", err, s)
	}
}

func TestParseSettingsBootstrapGroups(t *testing.T) {
	for groups, ok := range map[string]bool{
		"system:bootstrappers:nodes":                             true,
		"system:bootstrappers:nodes,system:bootstrappers:pool-a": true,
		"system:bootstrappers:a:b-c":                             true,
		"system:masters":                                         false,
		"system:bootstrappers:":                                  false,
		"system:bootstrappers:x-":                                false,
		"system:bootstrappers:Nodes":                             false,
		"system:bootstrappers:nodes,":                            false,
		"":                                                       false,
		"system:bootstrappers:nodes,system:masters":              false,
	} {
		_, err := parseSettings(append(fullArgs(), "--bootstrap-token-groups="+groups), noEnv, readOK)
		if (err == nil) != ok {
			t.Errorf("groups %q: err = %v, want ok = %v", groups, err, ok)
		}
	}
}

func TestParseSettingsNeedsClusterTokenWithoutMinting(t *testing.T) {
	_, err := parseSettings(fullArgs(), noEnv, readNoToken)
	if err == nil || !strings.Contains(err.Error(), "cluster.token") {
		t.Fatalf("err = %v, want a cluster.token error", err)
	}
	args := append(fullArgs(), "--bootstrap-token-ttl=20m")
	if _, err := parseSettings(args, noEnv, readNoToken); err != nil {
		t.Fatalf("minting on must not need cluster.token: %v", err)
	}
	empty := func(string) ([]byte, error) {
		return []byte("version: v1alpha1\ncluster:\n  token: \"\"\n"), nil
	}
	if _, err := parseSettings(fullArgs(), noEnv, empty); err == nil {
		t.Fatal("an empty cluster.token must be refused")
	}
}

func TestParseSettingsTokenNeedsPatchableConfig(t *testing.T) {
	for _, bad := range []string{"cluster: x\n", "cluster: []\n"} {
		read := func(string) ([]byte, error) {
			return []byte("version: v1alpha1\nmachine:\n  type: worker\n" + bad), nil
		}
		args := append(fullArgs(), "--bootstrap-token-ttl=20m")
		if _, err := parseSettings(args, noEnv, read); err == nil {
			t.Errorf("%q with minting on must be refused", bad)
		}
	}
}

func TestParseSettingsTokenTTLFloorWithTalosAPI(t *testing.T) {
	// The default 30s call timeout needs 2*(2*30s+10s) = 140s.
	for ttl, ok := range map[string]bool{"1m": false, "139s": false, "3m": true, "20m": true} {
		args := append(fullArgs(), "--worker-config-delivery=talos-api", "--bootstrap-token-ttl="+ttl)
		_, err := parseSettings(args, noEnv, readOK)
		if (err == nil) != ok {
			t.Errorf("talos-api ttl %s: err = %v, want ok = %v", ttl, err, ok)
		}
		if err != nil && (!strings.Contains(err.Error(), "--call-timeout 30s") ||
			!strings.Contains(err.Error(), "2m20s")) {
			t.Errorf("ttl %s: the error does not name both values: %v", ttl, err)
		}
	}
	// A shorter call timeout lowers the floor; user-data mode has none.
	args := append(fullArgs(), "--worker-config-delivery=talos-api",
		"--call-timeout=5s", "--bootstrap-token-ttl=1m")
	if _, err := parseSettings(args, noEnv, readOK); err != nil {
		t.Errorf("1m with a 5s call timeout: %v", err)
	}
	if _, err := parseSettings(append(fullArgs(), "--bootstrap-token-ttl=1m"), noEnv, readOK); err != nil {
		t.Errorf("user-data 1m: %v", err)
	}
}

func TestParseSettingsDelivery(t *testing.T) {
	s, err := parseSettings(fullArgs(), noEnv, readOK)
	if err != nil || s.Group.Delivery != "user-data" || s.needsKube() {
		t.Fatalf("default must be user-data without the Kubernetes API: %v %+v", err, s)
	}
	s, err = parseSettings(append(fullArgs(), "--worker-config-delivery=talos-api"), noEnv, readOK)
	if err != nil {
		t.Fatal(err)
	}
	if s.Group.Delivery != "talos-api" || s.Group.PushTimeout != 5*time.Minute || !s.needsKube() {
		t.Fatalf("talos-api settings: %+v", s.Group)
	}
	for _, tc := range []struct{ name, arg, want string }{
		{"unknown mode", "--worker-config-delivery=pigeon", "delivery"},
		{"zero timeout", "--config-push-timeout=0s", "push timeout"},
		{"budget over the window", "--config-push-timeout=9m", "provision error window"},
	} {
		args := append(fullArgs(), "--worker-config-delivery=talos-api", tc.arg)
		if tc.name == "unknown mode" {
			args = append(fullArgs(), tc.arg)
		}
		if _, err := parseSettings(args, noEnv, readOK); err == nil ||
			!strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err %v, want %q", tc.name, err, tc.want)
		}
	}
	env := func(k string) string {
		return map[string]string{"ONE_AUTOSCALER_WORKER_CONFIG_DELIVERY": "talos-api"}[k]
	}
	if s, err = parseSettings(fullArgs(), env, readOK); err != nil || s.Group.Delivery != "talos-api" {
		t.Fatalf("env delivery: %v %+v", err, s)
	}
}

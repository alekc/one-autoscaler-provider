package provider

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func gaugeValue(t *testing.T, g prometheus.Gauge) float64 {
	t.Helper()
	var m dto.Metric
	if err := g.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetGauge().GetValue()
}

// restricted lists the VM_RESTRICTED_ATTR names of the target OpenNebula
// that can show up as plain attribute names in a template.
var restricted = []string{
	"CONTEXT/FILES", "FILES=", "CPU_COST", "MEMORY_COST", "DISK_COST", "EMULATOR",
	"PCI=", "USER_PRIORITY", "PIN_POLICY", "HUGEPAGE_SIZE", "DEPLOY_ID",
	"MAC=", "BRIDGE=", "VLAN_ID", "VLAN_TAGGED_ID", "FILTER", "EXTERNAL=",
	"_BW=", "_PEAK_KB", "_IOPS_SEC", "_BYTES_SEC", "OPENNEBULA_MANAGED",
	"ORIGINAL_SIZE", "SIZE_PREV", "USER_INPUTS", "ETH0", "ETH1",
}

func TestAllocateTemplateHasNoRestrictedAttributes(t *testing.T) {
	cfg := testConfig()
	tpl := cfg.allocateTemplate("pool-a-abc123")
	for _, r := range restricted {
		if strings.Contains(tpl, r) {
			t.Errorf("template contains restricted %q:\n%s", r, tpl)
		}
	}
	if strings.Contains(tpl, "GRAPHICS") {
		t.Errorf("template must not open a console:\n%s", tpl)
	}
	for _, want := range []string{
		`NAME="pool-a-abc123"`, "CPU=4\n", "VCPU=4\n", "MEMORY=16384",
		`IMAGE_ID="11"`, `SIZE="51200"`, `NIC=[ NETWORK_ID="77" ]`,
		`SCHED_DS_REQUIREMENTS="ID=\"21\""`,
		`VMGROUP=[ VMGROUP_ID="12", ROLE="workers" ]`,
		"CONTEXT=[", `NETWORK="YES"`, `SET_HOSTNAME="$NAME"`, "USER_DATA=",
	} {
		if !strings.Contains(tpl, want) {
			t.Errorf("template lacks %q:\n%s", want, tpl)
		}
	}
}

func TestAllocateTemplateOptionalParts(t *testing.T) {
	cfg := testConfig()
	cfg.VMGroup, cfg.VMRole, cfg.DiskSizeMB = 0, "", 0
	tpl := cfg.allocateTemplate("x")
	if strings.Contains(tpl, "VMGROUP") || strings.Contains(tpl, "SIZE=") {
		t.Errorf("optional parts rendered:\n%s", tpl)
	}
}

func TestAllocateTemplateSeparatesCPUAndVCPU(t *testing.T) {
	cfg := testConfig()
	cfg.CPU, cfg.VCPU = 8, 16
	tpl := cfg.allocateTemplate("pool-a-abc123")
	if !strings.Contains(tpl, "\nCPU=8\nVCPU=16\n") {
		t.Fatalf("template does not separate CPU reservation from guest vCPUs:\n%s", tpl)
	}
}

func TestContextTemplateKeepsNetworkAndHostname(t *testing.T) {
	ctx := contextTemplate("QUJD")
	for _, want := range []string{`NETWORK="YES"`, `SET_HOSTNAME="$NAME"`, `USER_DATA="QUJD"`} {
		if !strings.Contains(ctx, want) {
			t.Errorf("context lacks %s: %s", want, ctx)
		}
	}
	for _, r := range restricted {
		if strings.Contains(ctx, r) {
			t.Errorf("context contains restricted %q", r)
		}
	}
}

func TestQuote(t *testing.T) {
	if got := quote(`a"b\c`); got != `"a\"b\\c"` {
		t.Fatalf("quote = %s", got)
	}
}

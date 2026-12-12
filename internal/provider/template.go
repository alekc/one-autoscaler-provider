package provider

import (
	"fmt"
	"strings"
)

// placeholderUserData is replaced before the VM leaves HOLD.
const placeholderUserData = "cGxhY2Vob2xkZXI="

func quote(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	return `"` + strings.ReplaceAll(s, `"`, `\"`) + `"`
}

// contextTemplate renders the full CONTEXT section. Talos reads USER_DATA
// and SET_HOSTNAME; NETWORK=YES makes OpenNebula generate the ETHn_* keys.
func contextTemplate(userData string) string {
	return fmt.Sprintf("CONTEXT=[\n  NETWORK=\"YES\",\n  SET_HOSTNAME=\"$NAME\",\n"+
		"  USER_DATA=%s ]\n", quote(userData))
}

// bareContextTemplate is the CONTEXT of a VM that gets its config by push:
// no USER_DATA key at all, so OpenNebula never holds the config.
const bareContextTemplate = "CONTEXT=[\n  NETWORK=\"YES\",\n  SET_HOSTNAME=\"$NAME\" ]\n"

// allocateTemplate renders the VM template for one worker. It carries only
// attributes a non-admin user may set.
func (c *Config) allocateTemplate(name string) string {
	vcpu := c.VCPU
	if vcpu == 0 {
		vcpu = c.CPU
	}
	var b strings.Builder
	fmt.Fprintf(&b, "NAME=%s\n", quote(name))
	fmt.Fprintf(&b, "CPU=%d\nVCPU=%d\nMEMORY=%d\n", c.CPU, vcpu, c.MemoryMB)
	b.WriteString("CPU_MODEL=[ MODEL=\"host-passthrough\" ]\n")
	b.WriteString("OS=[ ARCH=\"x86_64\", BOOT=\"disk0\" ]\n")
	fmt.Fprintf(&b, "DISK=[ IMAGE_ID=\"%d\"", c.DiskImage)
	if c.DiskSizeMB > 0 {
		fmt.Fprintf(&b, ", SIZE=\"%d\"", c.DiskSizeMB)
	}
	b.WriteString(" ]\n")
	fmt.Fprintf(&b, "NIC=[ NETWORK_ID=\"%d\" ]\n", c.VNet)
	b.WriteString("RAW=[ TYPE=\"kvm\", DATA=\"<devices><serial type='pty'>" +
		"<target port='0'/></serial><console type='pty'>" +
		"<target type='serial' port='0'/></console></devices>\" ]\n")
	fmt.Fprintf(&b, "SCHED_DS_REQUIREMENTS=%s\n", quote(fmt.Sprintf(`ID="%d"`, c.SystemDS)))
	if c.VMGroup > 0 {
		fmt.Fprintf(&b, "VMGROUP=[ VMGROUP_ID=\"%d\", ROLE=%s ]\n", c.VMGroup, quote(c.VMRole))
	}
	if c.talosAPI() {
		b.WriteString(bareContextTemplate)
	} else {
		b.WriteString(contextTemplate(placeholderUserData))
	}
	return b.String()
}

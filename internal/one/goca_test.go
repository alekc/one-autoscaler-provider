package one

import (
	"encoding/xml"
	"net/netip"
	"slices"
	"testing"

	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
)

// poolXML is a one.vmpool.info reply with a dual-stack NIC, a second NIC, a
// NIC without an address and an address that does not parse.
const poolXML = `<VM_POOL>
<VM>
  <ID>42</ID><UID>7</UID><GID>1</GID><NAME>pool-a-x1</NAME>
  <STATE>3</STATE><LCM_STATE>3</LCM_STATE><STIME>1767268800</STIME>
  <TEMPLATE>
    <NIC>
      <IP><![CDATA[192.0.2.10]]></IP>
      <IP6_GLOBAL><![CDATA[2001:db8::10]]></IP6_GLOBAL>
      <IP6_ULA><![CDATA[fd00::10]]></IP6_ULA>
      <IP6_LINK><![CDATA[fe80::10]]></IP6_LINK>
      <MAC><![CDATA[02:00:c0:00:02:0a]]></MAC>
      <NIC_ID><![CDATA[0]]></NIC_ID>
    </NIC>
    <NIC>
      <IP><![CDATA[198.51.100.7]]></IP>
      <IP6><![CDATA[2001:db8:1::7]]></IP6>
      <NIC_ID><![CDATA[1]]></NIC_ID>
    </NIC>
    <NIC>
      <MAC><![CDATA[02:00:00:00:00:01]]></MAC>
      <NIC_ID><![CDATA[2]]></NIC_ID>
    </NIC>
    <NIC>
      <IP><![CDATA[not-an-ip]]></IP>
      <NIC_ID><![CDATA[3]]></NIC_ID>
    </NIC>
  </TEMPLATE>
  <HISTORY_RECORDS>
    <HISTORY><SEQ>0</SEQ><RSTIME>1767268900</RSTIME></HISTORY>
    <HISTORY><SEQ>1</SEQ><RSTIME>1767269000</RSTIME></HISTORY>
    <HISTORY><SEQ>2</SEQ><RSTIME>0</RSTIME></HISTORY>
  </HISTORY_RECORDS>
</VM>
<VM>
  <ID>43</ID><UID>7</UID><GID>1</GID><NAME>pool-a-x2</NAME>
  <STATE>1</STATE><LCM_STATE>0</LCM_STATE><STIME>1767268800</STIME>
  <TEMPLATE></TEMPLATE>
</VM>
</VM_POOL>`

func TestFromGocaNICAddresses(t *testing.T) {
	var pool vm.Pool
	if err := xml.Unmarshal([]byte(poolXML), &pool); err != nil {
		t.Fatal(err)
	}
	if len(pool.VMs) != 2 {
		t.Fatalf("parsed %d VMs, want 2", len(pool.VMs))
	}
	got := fromGoca(&pool.VMs[0])
	if got.ID != 42 || got.Name != "pool-a-x1" || got.State != StateActive ||
		got.LCMState != LCMRunning {
		t.Fatalf("vm = %+v", got)
	}
	want := []netip.Addr{
		netip.MustParseAddr("192.0.2.10"), netip.MustParseAddr("2001:db8::10"),
		netip.MustParseAddr("fd00::10"), netip.MustParseAddr("198.51.100.7"),
		netip.MustParseAddr("2001:db8:1::7"),
	}
	if !slices.Equal(got.IPs, want) {
		t.Fatalf("IPs = %v, want %v", got.IPs, want)
	}
	if ips := fromGoca(&pool.VMs[1]).IPs; len(ips) != 0 {
		t.Fatalf("VM without NICs: IPs = %v", ips)
	}
}

func TestFromGocaStartedIsTheLatestRSTIME(t *testing.T) {
	var pool vm.Pool
	if err := xml.Unmarshal([]byte(poolXML), &pool); err != nil {
		t.Fatal(err)
	}
	if got := fromGoca(&pool.VMs[0]).Started; got.Unix() != 1767269000 {
		t.Fatalf("Started = %v, want unix 1767269000", got)
	}
	if got := fromGoca(&pool.VMs[1]).Started; !got.IsZero() {
		t.Fatalf("a VM never deployed has Started %v, want zero", got)
	}
}

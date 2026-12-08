package talosapi

import (
	"context"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
)

var loopback = netip.MustParseAddr("127.0.0.1")

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return c
}

func newFake(t *testing.T, configured bool) (*Fake, *Client) {
	t.Helper()
	f, err := NewFake(configured)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	return f, &Client{Port: f.Port(), ProbeWait: 200 * time.Millisecond}
}

func TestProbeMaintenance(t *testing.T) {
	_, c := newFake(t, false)
	got, err := c.Probe(ctx(t), loopback)
	if got != Maintenance || err != nil {
		t.Fatalf("Probe = %v, %v; want maintenance", got, err)
	}
}

func TestProbeConfiguredIsTheCertificateRequiredAlert(t *testing.T) {
	_, c := newFake(t, true)
	got, err := c.Probe(ctx(t), loopback)
	if got != Configured || err != nil {
		t.Fatalf("Probe = %v, %v; want configured", got, err)
	}
}

func TestProbeRefusedIsNotReady(t *testing.T) {
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	got, err := (&Client{Port: port}).Probe(ctx(t), loopback)
	if got != NotReady || err != nil {
		t.Fatalf("Probe = %v, %v; want not_ready", got, err)
	}
}

func TestProbeSilentPortIsNotReadyOnTimeout(t *testing.T) {
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	c, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	got, err := (&Client{Port: l.Addr().(*net.TCPAddr).Port}).Probe(c, loopback)
	if got != NotReady || err != nil {
		t.Fatalf("Probe = %v, %v; want not_ready", got, err)
	}
}

func TestProbeNonTLSServiceIsAnError(t *testing.T) {
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			_, _ = conn.Write([]byte("HTTP/1.1 400 Bad Request\r\n\r\n"))
			_ = conn.Close()
		}
	}()
	got, err := (&Client{Port: l.Addr().(*net.TCPAddr).Port}).Probe(ctx(t), loopback)
	if got != Failed || err == nil {
		t.Fatalf("Probe = %v, %v; want error", got, err)
	}
}

func TestApplySendsRawYAMLWithModeAuto(t *testing.T) {
	f, c := newFake(t, false)
	cfg := []byte("version: v1alpha1\nmachine:\n  type: worker\n")
	if err := c.Apply(ctx(t), loopback, cfg); err != nil {
		t.Fatal(err)
	}
	got := f.Applies()
	if len(got) != 1 || string(got[0]) != string(cfg) {
		t.Fatalf("applies = %q", got)
	}
	if m := f.Modes(); len(m) != 1 || m[0] != machineapi.ApplyConfigurationRequest_AUTO {
		t.Fatalf("modes = %v", m)
	}
}

func TestApplyFailureIsAnErrorWithoutTheConfig(t *testing.T) {
	f, c := newFake(t, false)
	f.SetFailApply(context.DeadlineExceeded)
	err := c.Apply(ctx(t), loopback, []byte("secret-config-body"))
	if err == nil {
		t.Fatal("want an error")
	}
	if got := err.Error(); strings.Contains(got, "secret-config-body") {
		t.Fatalf("error carries the config: %v", err)
	}
}

// Package talosapi talks to the apid of a Talos node that has no machine
// config yet (maintenance mode), the way talosctl apply-config --insecure
// does: TLS without server authentication.
package talosapi

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"syscall"
	"time"

	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/client"
)

// DefaultPort is the Talos apid port.
const DefaultPort = 50000

// Class is what a probe found on a node's apid port.
type Class int

const (
	// NotReady: nothing answered (refused, unreachable, timeout, reset).
	NotReady Class = iota
	// Maintenance: the node answered a TLS handshake with no client
	// certificate required, so it takes a config.
	Maintenance
	// Configured: the node demanded a client certificate, so it already has
	// a machine config.
	Configured
	// Failed: anything else.
	Failed
)

func (c Class) String() string {
	switch c {
	case NotReady:
		return "not_ready"
	case Maintenance:
		return "maintenance"
	case Configured:
		return "configured"
	}
	return "error"
}

// Client probes and configures nodes. The zero value uses DefaultPort.
type Client struct {
	// Port overrides DefaultPort (tests).
	Port int
	// ProbeWait is how long a completed handshake is watched for a late
	// alert; TLS 1.3 reports a missing client certificate only then.
	ProbeWait time.Duration
}

func (c *Client) addr(ip netip.Addr) string {
	p := c.Port
	if p == 0 {
		p = DefaultPort
	}
	return net.JoinHostPort(ip.String(), strconv.Itoa(p))
}

// insecureTLS is the client side of talosctl --insecure: encrypted, with the
// server certificate unchecked, because a new node's certificate is unknown.
func insecureTLS() *tls.Config {
	return &tls.Config{
		// #nosec G402 -- maintenance mode has no trusted certificate
		InsecureSkipVerify: true,
		MinVersion:         tls.VersionTLS12,
		NextProtos:         []string{"h2"},
	}
}

// Probe opens one TLS connection to the node and classifies the answer. It
// sends no request. The error is set for Failed only.
func (c *Client) Probe(ctx context.Context, ip netip.Addr) (Class, error) {
	var d net.Dialer
	raw, err := d.DialContext(ctx, "tcp", c.addr(ip))
	if err != nil {
		return classifyDial(err)
	}
	defer func() { _ = raw.Close() }()
	if dl, ok := ctx.Deadline(); ok {
		_ = raw.SetDeadline(dl)
	}
	conn := tls.Client(raw, insecureTLS())
	if err := conn.HandshakeContext(ctx); err != nil {
		return classifyHandshake(err)
	}
	wait := c.ProbeWait
	if wait <= 0 {
		wait = time.Second
	}
	_ = conn.SetReadDeadline(time.Now().Add(wait))
	var b [1]byte
	_, err = conn.Read(b[:])
	switch {
	case err == nil, isTimeout(err):
		return Maintenance, nil
	case strings.Contains(err.Error(), "certificate required"):
		return Configured, nil
	case errors.Is(err, syscall.ECONNRESET):
		return NotReady, nil
	}
	return Failed, err
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func classifyDial(err error) (Class, error) {
	if notReady(err) {
		return NotReady, nil
	}
	return Failed, err
}

func classifyHandshake(err error) (Class, error) {
	if strings.Contains(err.Error(), "certificate required") {
		return Configured, nil
	}
	if notReady(err) {
		return NotReady, nil
	}
	return Failed, err
}

// notReady reports refused, unreachable, timed out or reset connections.
func notReady(err error) bool {
	return isTimeout(err) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETUNREACH)
}

// Apply sends a machine config (raw YAML) to a node in maintenance mode,
// mode AUTO. The config is never logged or put in an error.
func (c *Client) Apply(ctx context.Context, ip netip.Addr, config []byte) error {
	cl, err := client.New(ctx, client.WithDefaultGRPCDialOptions(),
		client.WithTLSConfig(insecureTLS()), client.WithEndpoints(c.addr(ip)))
	if err != nil {
		return fmt.Errorf("talos client: %w", err)
	}
	defer func() { _ = cl.Close() }()
	_, err = cl.ApplyConfiguration(ctx, &machineapi.ApplyConfigurationRequest{
		Data: config, Mode: machineapi.ApplyConfigurationRequest_AUTO,
	})
	if err != nil {
		return fmt.Errorf("apply configuration: %w", err)
	}
	return nil
}

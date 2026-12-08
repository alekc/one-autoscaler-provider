package talosapi

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
)

// tlsServer accepts TLS connections and then stays silent. h2 selects
// whether it offers ALPN h2.
func tlsServer(t *testing.T, h2 bool) int {
	t.Helper()
	cert, err := selfSigned()
	if err != nil {
		t.Fatal(err)
	}
	tc := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	if h2 {
		tc.NextProtos = []string{"h2"}
	}
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				tc := tls.Server(c, tc)
				_ = tc.HandshakeContext(context.Background())
				time.Sleep(30 * time.Second)
				_ = c.Close()
			}()
		}
	}()
	return l.Addr().(*net.TCPAddr).Port
}

func TestProbeTLSWithoutH2IsNotMaintenance(t *testing.T) {
	c := &Client{Port: tlsServer(t, false), ProbeWait: 100 * time.Millisecond}
	got, err := c.Probe(ctx(t), loopback)
	if got != Failed || err == nil {
		t.Fatalf("Probe = %v, %v; want error", got, err)
	}
}

func TestProbeReadWindowIsCappedByTheContextDeadline(t *testing.T) {
	c := &Client{Port: tlsServer(t, true), ProbeWait: 20 * time.Second}
	cx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	got, err := c.Probe(cx, loopback)
	if got != NotReady || err != nil {
		t.Fatalf("Probe = %v, %v; want not_ready on the ctx deadline", got, err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("the probe outlived its context")
	}
}

func TestProbeCancellationIsAnErrorNotNotReady(t *testing.T) {
	c := &Client{Port: tlsServer(t, true), ProbeWait: 20 * time.Second}
	cx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	got, err := c.Probe(cx, loopback)
	if got != Failed || !errors.Is(err, context.Canceled) {
		t.Fatalf("Probe = %v, %v; want error context canceled", got, err)
	}
}

func TestApplyErrorKeepsOnlyTheCode(t *testing.T) {
	f, c := newFake(t, false)
	f.SetEcho(true)
	f.SetFailApply(errors.New("denied"))
	const sentinel = "sentinel-config-body"
	err := c.Apply(ctx(t), loopback, []byte(sentinel))
	var ae *ApplyError
	if !errors.As(err, &ae) || ae.Code != codes.Unavailable {
		t.Fatalf("err = %v, want an ApplyError with code Unavailable", err)
	}
	if strings.Contains(err.Error(), sentinel) || strings.Contains(err.Error(), "denied") {
		t.Fatalf("the remote message leaked: %v", err)
	}
}

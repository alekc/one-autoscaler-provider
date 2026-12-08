package talosapi

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
)

// Fake is a Talos apid on loopback with a self-signed certificate, for tests
// and the fake server. In maintenance mode it takes ApplyConfiguration; once
// configured it demands a client certificate, as a configured node does.
type Fake struct {
	machineapi.UnimplementedMachineServiceServer

	lis net.Listener
	gs  *grpc.Server

	mu         sync.Mutex
	configured bool
	applies    [][]byte
	modes      []machineapi.ApplyConfigurationRequest_Mode
	// DropReply makes the node take the config and then fail the call, like
	// a reply lost on the way back.
	dropReply bool
	// stayMaint keeps a node that took the config in maintenance mode, until
	// SetConfigured flips it: the window before it reboots into mTLS.
	stayMaint bool
	// failApply makes the call fail before the config is taken.
	failApply error
	// echo makes a failed call repeat the request body in its message.
	echo bool
	// OnApply, when set, sees the config of each accepted call.
	onApply func([]byte)
}

// NewFake starts a fake on 127.0.0.1 with a free port. configured starts it
// as an already configured node.
func NewFake(configured bool) (*Fake, error) {
	cert, err := selfSigned()
	if err != nil {
		return nil, err
	}
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	f := &Fake{lis: lis, configured: configured}
	tc := &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			c := &tls.Config{MinVersion: tls.VersionTLS12,
				Certificates: []tls.Certificate{cert}, NextProtos: []string{"h2"}}
			if f.isConfigured() {
				c.ClientAuth = tls.RequireAndVerifyClientCert
				c.ClientCAs = x509.NewCertPool()
			}
			return c, nil
		},
	}
	f.gs = grpc.NewServer(grpc.Creds(credentials.NewTLS(tc)))
	machineapi.RegisterMachineServiceServer(f.gs, f)
	go func() { _ = f.gs.Serve(lis) }()
	return f, nil
}

func selfSigned() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fake-talos"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}

// Port is the port the fake listens on.
func (f *Fake) Port() int { return f.lis.Addr().(*net.TCPAddr).Port }

// Close stops the fake.
func (f *Fake) Close() { f.gs.Stop() }

func (f *Fake) isConfigured() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.configured
}

// SetEcho makes failing calls repeat the request body in their message.
func (f *Fake) SetEcho(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.echo = v
}

// Configured reports whether the node has taken a config (it now demands a
// client certificate).
func (f *Fake) Configured() bool { return f.isConfigured() }

// SetConfigured switches the node between maintenance and configured.
func (f *Fake) SetConfigured(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.configured = v
}

// SetStayMaintenance keeps the node answering in maintenance mode after it
// took a config, until SetConfigured(true).
func (f *Fake) SetStayMaintenance(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stayMaint = v
}

// SetDropReply makes the next calls take the config and then fail.
func (f *Fake) SetDropReply(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dropReply = v
}

// SetFailApply makes the next calls fail before taking the config.
func (f *Fake) SetFailApply(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failApply = err
}

// OnApply sets a callback run for each accepted config.
func (f *Fake) OnApply(fn func([]byte)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onApply = fn
}

// Applies returns the configs taken so far.
func (f *Fake) Applies() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]byte(nil), f.applies...)
}

// Modes returns the apply mode of each accepted call.
func (f *Fake) Modes() []machineapi.ApplyConfigurationRequest_Mode {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]machineapi.ApplyConfigurationRequest_Mode(nil), f.modes...)
}

// ApplyConfiguration records the config and turns the node into a configured
// one.
func (f *Fake) ApplyConfiguration(_ context.Context, req *machineapi.ApplyConfigurationRequest) (*machineapi.ApplyConfigurationResponse, error) {
	f.mu.Lock()
	if f.failApply != nil {
		msg := f.failApply.Error()
		if f.echo {
			msg += " " + string(req.GetData())
		}
		f.mu.Unlock()
		return nil, status.Error(codes.Unavailable, msg)
	}
	if f.configured {
		f.mu.Unlock()
		return nil, errors.New("fake: already configured")
	}
	data := append([]byte(nil), req.GetData()...)
	f.applies = append(f.applies, data)
	f.modes = append(f.modes, req.GetMode())
	f.configured = !f.stayMaint
	drop, cb := f.dropReply, f.onApply
	f.mu.Unlock()
	if cb != nil {
		cb(data)
	}
	if drop {
		return nil, status.Error(codes.Unavailable, "fake: reply lost")
	}
	return &machineapi.ApplyConfigurationResponse{}, nil
}

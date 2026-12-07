package serve_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	"github.com/alekc/one-autoscaler-provider/internal/provider"
	"github.com/alekc/one-autoscaler-provider/internal/serve"
	pb "github.com/alekc/one-autoscaler-provider/proto"
)

type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func newCA(t *testing.T, cn string) authority {
	t.Helper()
	key := newKey(t)
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return authority{cert: cert, key: key,
		pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue returns the PEM certificate and key of a leaf signed by ca.
func (ca authority) issue(t *testing.T, cn string, usage x509.ExtKeyUsage) (certPEM, keyPEM []byte) {
	t.Helper()
	key := newKey(t)
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{usage},
		DNSNames:    []string{"localhost"}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	kb, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kb})
}

func write(t *testing.T, dir, name string, b []byte) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func clientPair(t *testing.T, certPEM, keyPEM []byte) []tls.Certificate {
	t.Helper()
	c, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return []tls.Certificate{c}
}

// startMTLS serves a provider over mTLS on a loopback port and returns the
// address and a pool trusting the server's CA.
func startMTLS(t *testing.T, serverCA, clientCA authority) (string, *x509.CertPool) {
	t.Helper()
	dir := t.TempDir()
	srvCert, srvKey := serverCA.issue(t, "server", x509.ExtKeyUsageServerAuth)
	tc, err := serve.TLS{
		Cert:     write(t, dir, "tls.crt", srvCert),
		Key:      write(t, dir, "tls.key", srvKey),
		ClientCA: write(t, dir, "ca.crt", clientCA.pem),
	}.Config()
	if err != nil {
		t.Fatal(err)
	}
	cfg := provider.Config{
		GroupID: "pool-a", PoolLabel: "example.com/pool", Pool: "pool-a",
		Min: 0, Max: 2, Prefix: "pool-a-",
		CPU: 4, MemoryMB: 16384, DiskImage: 1, DiskSizeMB: 51200, SystemDS: 2, VNet: 3,
		WorkerConfig: []byte("version: v1alpha1\nmachine:\n  type: worker\n"),
		NodeCPU:      "4", NodeMemory: "16Gi", NodePods: 110,
		PlacementTimeout: 5 * time.Minute, ProvisionErrorWindow: 15 * time.Minute,
		StaleBound: 2 * time.Minute, CallTimeout: 5 * time.Second,
		RefreshRPCTimeout: 3 * time.Second,
	}
	srv, err := provider.New(cfg, one.NewFake(100), 100, slog.New(slog.DiscardHandler), nil)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = serve.GRPC(ctx, lis, srv, tc); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(serverCA.pem)
	return lis.Addr().String(), pool
}

// nodeGroups makes one NodeGroups RPC with the given client TLS config.
func nodeGroups(t *testing.T, addr string, tc *tls.Config) error {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(tc)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = pb.NewCloudProviderClient(conn).NodeGroups(ctx, &pb.NodeGroupsRequest{})
	return err
}

func TestMTLS(t *testing.T) {
	serverCA := newCA(t, "server ca")
	clientCA := newCA(t, "client ca")
	other := newCA(t, "other ca")
	addr, pool := startMTLS(t, serverCA, clientCA)
	base := func() *tls.Config {
		return &tls.Config{RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS12}
	}
	// present always sends the pair, even when the server did not list its CA.
	present := func(c, k []byte) *tls.Config {
		tc := base()
		pair := clientPair(t, c, k)[0]
		tc.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return &pair, nil
		}
		return tc
	}
	refused := func(t *testing.T, err error) {
		t.Helper()
		if got := status.Code(err); got != codes.Unavailable {
			t.Fatalf("code %v (%v), want Unavailable", got, err)
		}
	}

	t.Run("no client certificate is refused", func(t *testing.T) {
		refused(t, nodeGroups(t, addr, base()))
	})
	t.Run("client certificate from another CA is refused", func(t *testing.T) {
		c, k := other.issue(t, "intruder", x509.ExtKeyUsageClientAuth)
		refused(t, nodeGroups(t, addr, present(c, k)))
	})
	t.Run("client certificate from the trusted CA is accepted", func(t *testing.T) {
		c, k := clientCA.issue(t, "autoscaler", x509.ExtKeyUsageClientAuth)
		if err := nodeGroups(t, addr, present(c, k)); err != nil {
			t.Fatalf("RPC with a good client certificate: %v", err)
		}
	})
}

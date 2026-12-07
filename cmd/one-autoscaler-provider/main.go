// Command one-autoscaler-provider is a cluster-autoscaler externalgrpc cloud
// provider backed by OpenNebula.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/alekc/one-autoscaler-provider/internal/bootstrap"
	"github.com/alekc/one-autoscaler-provider/internal/csrapprove"
	"github.com/alekc/one-autoscaler-provider/internal/nodegc"
	"github.com/alekc/one-autoscaler-provider/internal/one"
	"github.com/alekc/one-autoscaler-provider/internal/provider"
	"github.com/alekc/one-autoscaler-provider/internal/serve"
)

const (
	syncEvery = time.Minute
	gcEvery   = 30 * time.Second
)

// coreClient returns the in-cluster client, the only cluster access. It is
// needed by the Node GC, bootstrap token minting and the CSR approver.
func coreClient() (kubernetes.Interface, error) {
	rc, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf(
			"node gc, bootstrap tokens and csr approve need in-cluster config: %w", err)
	}
	rc.UserAgent = "one-autoscaler-provider"
	return kubernetes.NewForConfig(rc)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "one-autoscaler-provider:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := parseSettings(os.Args[1:], os.Getenv, os.ReadFile)
	if err != nil {
		return fmt.Errorf("invalid configuration:\n%w", err)
	}
	token, err := readAuth(cfg.AuthFile)
	if err != nil {
		return err
	}
	var tc *tls.Config
	if cfg.TLS.Enabled() {
		if tc, err = cfg.TLS.Config(); err != nil {
			return err
		}
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client := one.NewGoca(cfg.Endpoint, token, cfg.Group.CallTimeout)
	uctx, cancel := context.WithTimeout(ctx, cfg.Group.CallTimeout)
	uid, err := client.UserID(uctx)
	cancel()
	if err != nil {
		return fmt.Errorf("resolve OpenNebula user: %w", err)
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	var kube kubernetes.Interface
	if cfg.NodeGC || cfg.BootstrapTTL > 0 || cfg.CSRApprove {
		if kube, err = coreClient(); err != nil {
			return err
		}
	}
	if cfg.BootstrapTTL > 0 {
		cfg.Group.Tokens = bootstrap.New(kube.CoreV1().Secrets(bootstrap.Namespace),
			cfg.BootstrapTTL, cfg.BootstrapGroups, log, nil)
	}
	srv, err := provider.New(cfg.Group, client, uid, log, provider.NewMetrics(reg))
	if err != nil {
		return err
	}
	var gc *nodegc.Collector
	if cfg.NodeGC {
		if gc, err = nodegc.New(cfg.NodeGCConfig, kube.CoreV1().Nodes(), srv, log,
			nodegc.NewMetrics(reg)); err != nil {
			return err
		}
	}
	var approver *csrapprove.Approver
	if cfg.CSRApprove {
		if approver, err = csrapprove.New(cfg.CSRApproveConfig, kube, srv, log,
			csrapprove.NewMetrics(reg)); err != nil {
			return err
		}
	}
	if err := srv.Sync(ctx); err != nil {
		log.Warn("first listing failed, Refresh fails until one succeeds", "err", err)
	}
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return err
	}
	log.Info("serving", "listen", cfg.Listen, "uid", uid, "mtls", tc != nil,
		"node_gc", gc != nil, "bootstrap_token_ttl", cfg.BootstrapTTL.String(),
		"csr_approve", approver != nil)

	ctx, cancelAll := context.WithCancel(ctx)
	defer cancelAll()
	var wg sync.WaitGroup
	// One slot per spawn below, so no sender blocks before wg.Done.
	errc := make(chan error, 5)
	spawn := func(f func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := f()
			if err != nil {
				cancelAll()
			}
			errc <- err
		}()
	}
	spawn(func() error { srv.Run(ctx); return nil })
	spawn(func() error {
		t := time.NewTicker(syncEvery)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-t.C:
				if err := srv.Sync(ctx); err != nil {
					log.Warn("periodic listing failed", "err", err)
				}
			}
		}
	})
	spawn(func() error { return serve.Metrics(ctx, cfg.MetricsListen, reg, log) })
	if gc != nil {
		spawn(func() error { gc.Run(ctx, gcEvery); return nil })
	}
	if approver != nil {
		spawn(func() error { approver.Run(ctx); return nil })
	}
	errs := []error{serve.GRPC(ctx, lis, srv, tc)}
	cancelAll()
	wg.Wait()
	close(errc)
	for e := range errc {
		errs = append(errs, e)
	}
	return errors.Join(errs...)
}

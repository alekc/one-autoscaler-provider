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
	"github.com/alekc/one-autoscaler-provider/internal/talosapi"
)

const (
	syncEvery = time.Minute
	gcEvery   = 30 * time.Second
	// pushEvery is how often new VMs are probed for the worker config push.
	pushEvery = 10 * time.Second
)

// checkNodeList fails startup when the Node list is denied, since a push
// without it could configure a VM that already joined.
func checkNodeList(ctx context.Context, n provider.NodeLister, timeout time.Duration) error {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if _, err := n.ProviderIDs(cctx); err != nil {
		return fmt.Errorf("talos-api delivery needs the Node list RBAC "+
			"(nodes: list): %w", err)
	}
	return nil
}

// coreClient returns the in-cluster client, the only cluster access. The Node
// GC, bootstrap tokens, the CSR approver and the config push need it.
func coreClient() (kubernetes.Interface, error) {
	rc, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf(
			"node gc, bootstrap tokens, csr approve and the config push need in-cluster config: %w", err)
	}
	rc.UserAgent = "one-autoscaler-provider"
	return kubernetes.NewForConfig(rc)
}

func main() {
	run := run
	if len(os.Args) > 1 && os.Args[1] == "probe-talos" {
		run = func() error { return probeTalos(os.Args[2:], os.Stdout) }
	}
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
	if cfg.needsKube() {
		if kube, err = coreClient(); err != nil {
			return err
		}
	}
	if cfg.Group.Delivery == provider.DeliveryTalosAPI {
		cfg.Group.Maintenance = &talosapi.Client{}
		cfg.Group.Nodes = provider.NewNodeLister(kube.CoreV1().Nodes())
		if err := checkNodeList(ctx, cfg.Group.Nodes, cfg.Group.CallTimeout); err != nil {
			return err
		}
	}
	// Left nil without minting: a nil *Registry would make a non-nil interface.
	var tokens csrapprove.Tokens
	if cfg.BootstrapTTL > 0 {
		m := bootstrap.New(kube.CoreV1().Secrets(bootstrap.Namespace),
			cfg.BootstrapTTL, cfg.BootstrapGroups, log, nil)
		cfg.Group.Tokens, tokens = m, m.Registry()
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
	if cfg.CSRApprove || cfg.CSRApproveClient {
		if approver, err = csrapprove.New(cfg.CSRApproveConfig, kube, srv, tokens, log,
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
		"csr_approve", cfg.CSRApprove, "csr_approve_client", cfg.CSRApproveClient,
		"worker_config_delivery", cfg.Group.Delivery)

	ctx, cancelAll := context.WithCancel(ctx)
	defer cancelAll()
	var wg sync.WaitGroup
	jobs := []func() error{
		func() error { srv.Run(ctx); return nil },
		func() error {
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
		},
		func() error { return serve.Metrics(ctx, cfg.MetricsListen, reg, log) },
	}
	if gc != nil {
		jobs = append(jobs, func() error { gc.Run(ctx, gcEvery); return nil })
	}
	if approver != nil {
		jobs = append(jobs, func() error { approver.Run(ctx); return nil })
	}
	if cfg.Group.Delivery == provider.DeliveryTalosAPI {
		jobs = append(jobs, func() error { srv.RunPusher(ctx, pushEvery); return nil })
	}
	// One slot per job, so no sender blocks before wg.Done.
	errc := make(chan error, len(jobs))
	for _, f := range jobs {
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
	errs := []error{serve.GRPC(ctx, lis, srv, tc)}
	cancelAll()
	wg.Wait()
	close(errc)
	for e := range errc {
		errs = append(errs, e)
	}
	return errors.Join(errs...)
}

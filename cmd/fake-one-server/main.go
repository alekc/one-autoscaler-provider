// Command fake-one-server runs the provider against an in-memory OpenNebula.
// It exists for the contract test and is not part of the image.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	"github.com/alekc/one-autoscaler-provider/internal/provider"
	"github.com/alekc/one-autoscaler-provider/internal/serve"
	"github.com/alekc/one-autoscaler-provider/internal/talosapi"
)

const (
	uid    = 100
	prefix = "pool-a-"
)

const workerConfig = "version: v1alpha1\nmachine:\n  type: worker\n  kubelet:\n" +
	"    extraArgs:\n      rotate-server-certificates: \"true\"\n"

func main() {
	listen := flag.String("listen", "127.0.0.1:0", "gRPC listen address")
	opts := options{}
	flag.BoolVar(&opts.failAllocate, "fail-allocate", false, "make the first Allocate fail")
	flag.BoolVar(&opts.seedUnknown, "seed-unknown", false,
		"seed a long-running member in the UNKNOWN LCM state")
	flag.BoolVar(&opts.talosAPI, "talos-api", false,
		"deliver the worker config by push to a fake Talos maintenance server")
	flag.StringVar(&opts.pushLog, "push-log", "",
		"with --talos-api: file that receives the last config pushed")
	control := flag.Bool("control", false,
		"read commands from stdin, one per line, each answered by one line: "+
			"start <name> (READY {json}), stop <name>, hold <age-seconds> (VM <id>), "+
			"age <id> <seconds>, count (COUNT <n>)")
	maxSize := flag.Int("max-size", 5, "node group max size")
	flag.Parse()
	var err error
	if *control {
		err = runControl(*maxSize, os.Stdin, os.Stdout)
	} else {
		err = run(*listen, opts)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "fake-one-server:", err)
		os.Exit(1)
	}
}

// options switch on the failure scenarios of the contract test.
type options struct {
	failAllocate bool
	seedUnknown  bool
	talosAPI     bool
	pushLog      string
}

// noNodes is a NodeLister for a cluster where no pool Node ever joins.
type noNodes struct{}

func (noNodes) ProviderIDs(context.Context) (map[int]bool, error) { return map[int]bool{}, nil }

func providerConfig(maxSize int) provider.Config {
	return provider.Config{
		GroupID: "pool-a", PoolLabel: "example.com/pool", Pool: "pool-a",
		Min: 0, Max: maxSize, Prefix: prefix,
		CPU: 4, MemoryMB: 16384, DiskImage: 1, DiskSizeMB: 51200, SystemDS: 2, VNet: 3,
		WorkerConfig: []byte(workerConfig),
		NodeCPU:      "4", NodeMemory: "16Gi", NodePods: 110,
		PlacementTimeout: 5 * time.Minute, ProvisionErrorWindow: 15 * time.Minute,
		StaleBound: 2 * time.Minute, CallTimeout: 5 * time.Second,
		RefreshRPCTimeout: 3 * time.Second,
	}
}

func run(addr string, opts options) error {
	f := one.NewFake(uid)
	f.AutoRun = true
	seed := map[string]int{
		"member":     f.Add(uid, prefix+"seed01", one.StateActive, one.LCMRunning),
		"foreign":    f.Add(999, prefix+"other1", one.StateActive, one.LCMRunning),
		"unprefixed": f.Add(uid, "someone-elses-vm", one.StateActive, one.LCMRunning),
	}
	if opts.seedUnknown {
		id := f.Add(uid, prefix+"unkn01", one.StateActive, one.LCMUnknown)
		f.SetCreated(id, time.Now().Add(-72*time.Hour))
		seed["unknown"] = id
	}
	if opts.failAllocate {
		f.FailNext("allocate", errors.New("fake: quota exceeded"))
	}
	cfg := providerConfig(5)
	var tf *talosapi.Fake
	if opts.talosAPI {
		var err error
		if tf, err = startTalos(f, &cfg, opts.pushLog); err != nil {
			return err
		}
		defer tf.Close()
	}
	srv, err := provider.New(cfg, f, uid, slog.New(slog.DiscardHandler), nil)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := srv.Sync(ctx); err != nil {
		return err
	}
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	go srv.Run(ctx)
	if tf != nil {
		go srv.RunPusher(ctx, 100*time.Millisecond)
	}
	ready, _ := json.Marshal(map[string]any{"addr": lis.Addr().String(), "seed": seed})
	fmt.Printf("READY %s\n", ready)
	return serve.GRPC(ctx, lis, srv, nil)
}

// writeAtomic writes path through a temp file in the same directory and a
// rename, so a reader never sees a partial file.
func writeAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".push-*")
	if err != nil {
		return err
	}
	_, werr := tmp.Write(data)
	if cerr := tmp.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		_ = os.Remove(tmp.Name())
		return werr
	}
	return os.Rename(tmp.Name(), path)
}

// startTalos starts a fake apid on loopback and switches cfg to delivery by
// push. Each config taken is written to pushLog.
func startTalos(f *one.Fake, cfg *provider.Config, pushLog string) (*talosapi.Fake, error) {
	tf, err := talosapi.NewFake(false)
	if err != nil {
		return nil, err
	}
	if pushLog != "" {
		tf.OnApply(func(data []byte) { _ = writeAtomic(pushLog, data) })
	}
	f.DefaultIP = netip.MustParseAddr("127.0.0.1")
	cfg.Delivery, cfg.PushTimeout = provider.DeliveryTalosAPI, 5*time.Minute
	cfg.Maintenance = &talosapi.Client{Port: tf.Port(), ProbeWait: 100 * time.Millisecond}
	cfg.Nodes = noNodes{}
	return tf, nil
}

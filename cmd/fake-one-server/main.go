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
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	"github.com/alekc/one-autoscaler-provider/internal/provider"
	"github.com/alekc/one-autoscaler-provider/internal/serve"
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
}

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
	srv, err := provider.New(providerConfig(5), f, uid, slog.New(slog.DiscardHandler), nil)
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
	ready, _ := json.Marshal(map[string]any{"addr": lis.Addr().String(), "seed": seed})
	fmt.Printf("READY %s\n", ready)
	return serve.GRPC(ctx, lis, srv, nil)
}

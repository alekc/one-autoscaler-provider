package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	"github.com/alekc/one-autoscaler-provider/internal/provider"
	pb "github.com/alekc/one-autoscaler-provider/proto"
)

// replica is one provider server on the shared fake.
type replica struct {
	gs     *grpc.Server
	cancel context.CancelFunc
	done   chan struct{}
}

// runControl runs several provider servers over one fake OpenNebula, driven
// by one command per line on in and answered by one line each on out:
//
//	start <name>        new server; "READY {"name":..,"addr":..}"
//	stop <name>         hard stop, as a killed pod; "OK"
//	hold <age-seconds>  a VM left on HOLD by a dead server; "VM <id>"
//	age <id> <seconds>  make a VM older; "OK"
//	count               VMs in the fake; "COUNT <n>"
func runControl(maxSize int, in io.Reader, out io.Writer) error {
	f := one.NewFake(uid)
	f.AutoRun = true
	replicas := map[string]*replica{}
	defer func() {
		for _, r := range replicas {
			r.stop()
		}
	}()
	reply := func(format string, a ...any) { _, _ = fmt.Fprintf(out, format+"\n", a...) }
	sc := bufio.NewScanner(in)
	for sc.Scan() {
		f1 := strings.Fields(sc.Text())
		if len(f1) == 0 {
			continue
		}
		switch f1[0] {
		case "start", "stop":
			if len(f1) != 2 {
				return fmt.Errorf("usage: %s <name>", f1[0])
			}
			if f1[0] == "stop" {
				r, ok := replicas[f1[1]]
				if !ok {
					return fmt.Errorf("no replica %q", f1[1])
				}
				r.stop()
				delete(replicas, f1[1])
				reply("OK")
				continue
			}
			r, addr, err := startReplica(f, maxSize)
			if err != nil {
				return err
			}
			replicas[f1[1]] = r
			b, _ := json.Marshal(map[string]string{"name": f1[1], "addr": addr})
			reply("READY %s", b)
		case "hold", "age":
			if err := adjust(f, f1, reply); err != nil {
				return err
			}
		case "count":
			reply("COUNT %d", len(f.All()))
		default:
			return fmt.Errorf("unknown command %q", f1[0])
		}
	}
	return sc.Err()
}

func adjust(f *one.Fake, args []string, reply func(string, ...any)) error {
	nums := make([]int, 0, 2)
	for _, a := range args[1:] {
		n, err := strconv.Atoi(a)
		if err != nil {
			return fmt.Errorf("%s: %w", args[0], err)
		}
		nums = append(nums, n)
	}
	switch {
	case args[0] == "hold" && len(nums) == 1:
		id := f.Add(uid, prefix+"hold01", one.StateHold, 0)
		f.SetCreated(id, time.Now().Add(-time.Duration(nums[0])*time.Second))
		reply("VM %d", id)
	case args[0] == "age" && len(nums) == 2:
		f.SetCreated(nums[0], time.Now().Add(-time.Duration(nums[1])*time.Second))
		reply("OK")
	default:
		return fmt.Errorf("bad arguments for %s", args[0])
	}
	return nil
}

// startReplica starts a provider server on f, listing the fake first as the
// real binary does at startup.
func startReplica(f *one.Fake, maxSize int) (*replica, string, error) {
	srv, err := provider.New(providerConfig(maxSize), f, uid, slog.New(slog.DiscardHandler), nil)
	if err != nil {
		return nil, "", err
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := srv.Sync(ctx); err != nil {
		cancel()
		return nil, "", err
	}
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		return nil, "", err
	}
	r := &replica{gs: grpc.NewServer(), cancel: cancel, done: make(chan struct{})}
	pb.RegisterCloudProviderServer(r.gs, srv)
	go srv.Run(ctx)
	go func() { _ = r.gs.Serve(lis); close(r.done) }()
	return r, lis.Addr().String(), nil
}

// stop drops the server without draining, like a killed pod.
func (r *replica) stop() {
	r.cancel()
	r.gs.Stop()
	<-r.done
}

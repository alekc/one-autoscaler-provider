package main

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"
)

func TestProbeTalosUsage(t *testing.T) {
	var out bytes.Buffer
	for _, args := range [][]string{nil, {"a", "b"}, {"not-an-ip"}} {
		if err := probeTalos(args, &out); err == nil {
			t.Errorf("args %v: want an error", args)
		}
	}
}

func TestProbeTalosPrintsNotReadyForARefusedPort(t *testing.T) {
	// Nothing listens on 50000 of a closed loopback socket in CI; skip when
	// something does.
	if l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:50000"); err != nil {
		t.Skip("port 50000 is in use")
	} else {
		_ = l.Close()
	}
	var out bytes.Buffer
	if err := probeTalos([]string{"127.0.0.1"}, &out); err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(out.String()); got != "not_ready" {
		t.Fatalf("output %q, want not_ready", got)
	}
}

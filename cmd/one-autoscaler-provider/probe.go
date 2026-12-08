package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"time"

	"github.com/alekc/one-autoscaler-provider/internal/talosapi"
)

// probeTalos is the probe-talos subcommand: one TLS handshake against a
// node's apid, printing what it found. It never sends a config.
func probeTalos(args []string, out io.Writer) error {
	if len(args) != 1 {
		return errors.New("usage: probe-talos <ip>")
	}
	ip, err := netip.ParseAddr(args[0])
	if err != nil {
		return fmt.Errorf("probe-talos: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	class, err := (&talosapi.Client{}).Probe(ctx, ip.Unmap())
	if err != nil {
		return fmt.Errorf("probe-talos %s: %w", ip, err)
	}
	_, werr := fmt.Fprintln(out, class.String())
	return werr
}

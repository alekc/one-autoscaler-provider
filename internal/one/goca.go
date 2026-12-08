package one

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	oneerr "github.com/OpenNebula/one/src/oca/go/src/goca/errors"
	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/shared"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
)

// Goca implements Client over the OpenNebula XML-RPC API.
type Goca struct {
	ctl *goca.Controller
}

// NewGoca connects with a "user:password" token. Nothing is sent yet.
func NewGoca(endpoint, token string, timeout time.Duration) *Goca {
	conf := goca.OneConfig{Token: token, Endpoint: endpoint}
	hc := &http.Client{Timeout: timeout}
	return &Goca{ctl: goca.NewController(goca.NewClient(conf, hc))}
}

func notFound(err error) bool {
	var re *oneerr.ResponseError
	return errors.As(err, &re) && re.Code == oneerr.OneNoExistsError
}

func fromGoca(v *vm.VM) VM {
	return VM{
		ID: v.ID, UID: v.UID, Name: v.Name,
		State: v.StateRaw, LCMState: v.LCMStateRaw,
		Created: time.Unix(int64(v.STime), 0),
		Started: started(v),
		IPs:     nicIPs(v),
	}
}

// started returns the RSTIME of the latest history record that has one.
func started(v *vm.VM) time.Time {
	var t time.Time
	for _, h := range v.HistoryRecords {
		if h.RSTime > 0 {
			if r := time.Unix(int64(h.RSTime), 0); r.After(t) {
				t = r
			}
		}
	}
	return t
}

// nicAddrKeys are the NIC attributes that hold an address of the VM.
var nicAddrKeys = []shared.NICKeys{shared.IP, shared.IP6, shared.IP6_GLOBAL, shared.IP6_ULA}

// nicIPs returns the addresses of every NIC. A value that does not parse is
// skipped: it can only make a later IP match fail.
func nicIPs(v *vm.VM) []netip.Addr {
	var out []netip.Addr
	for _, nic := range v.Template.GetNICs() {
		for _, k := range nicAddrKeys {
			s, err := nic.GetStr(string(k))
			if err != nil || s == "" {
				continue
			}
			if a, err := netip.ParseAddr(strings.TrimSpace(s)); err == nil {
				out = append(out, a.Unmap())
			}
		}
	}
	return out
}

func (g *Goca) UserID(ctx context.Context) (int, error) {
	u, err := g.ctl.User(-1).InfoContext(ctx, false)
	if err != nil {
		return 0, err
	}
	return u.ID, nil
}

func (g *Goca) Allocate(ctx context.Context, tpl string, hold bool) (int, error) {
	return g.ctl.VMs().CreateContext(ctx, tpl, hold)
}

// UpdateContext calls one.vm.updateconf in merge mode (update_type 1), which
// goca's UpdateConf cannot select.
func (g *Goca) UpdateContext(ctx context.Context, id int, tpl string) error {
	_, err := g.ctl.Client.CallContext(ctx, "one.vm.updateconf", id, tpl, 1)
	return err
}

func (g *Goca) Release(ctx context.Context, id int) error {
	return g.ctl.VM(id).ReleaseContext(ctx)
}

func (g *Goca) Info(ctx context.Context, id int) (VM, error) {
	v, err := g.ctl.VM(id).InfoContext(ctx, false)
	if err != nil {
		if notFound(err) {
			return VM{}, ErrNotFound
		}
		return VM{}, err
	}
	return fromGoca(v), nil
}

func (g *Goca) ListMine(ctx context.Context) ([]VM, error) {
	// State -1 means any state except DONE.
	f := goca.NewVMFilter(parameters.PoolWhoMine, -1, -1, -1)
	pool, err := g.ctl.VMs().InfoFilterContext(ctx, f)
	if err != nil {
		return nil, err
	}
	out := make([]VM, 0, len(pool.VMs))
	for i := range pool.VMs {
		out = append(out, fromGoca(&pool.VMs[i]))
	}
	return out, nil
}

func (g *Goca) TerminateHard(ctx context.Context, id int) error {
	err := g.ctl.VM(id).TerminateHardContext(ctx)
	if err != nil && notFound(err) {
		return ErrNotFound
	}
	return err
}

func (g *Goca) UsedLeases(ctx context.Context, vnetID int) (int, error) {
	vn, err := g.ctl.VirtualNetwork(vnetID).InfoContext(ctx, false)
	if err != nil {
		return 0, fmt.Errorf("vnet %d: %w", vnetID, err)
	}
	return vn.UsedLeases, nil
}

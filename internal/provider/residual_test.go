package provider

import (
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"github.com/alekc/one-autoscaler-provider/internal/one"
	pb "github.com/alekc/one-autoscaler-provider/proto"
)

// A member recreated or resumed into PENDING long after it was created was a
// node once: it must not get error info, which would make CA delete it.
func TestOldVMBackInPendingHasNoErrorInfo(t *testing.T) {
	cfg := testConfig()
	now := time.Now()
	for _, st := range []int{one.StatePending, one.StateHold} {
		old := one.VM{ID: 7, State: st, Created: now.Add(-2 * time.Hour)}
		if s := cfg.instanceStatus(old, false, now); s.ErrorInfo != nil {
			t.Errorf("state %d, 2h old: error info %v", st, s.ErrorInfo)
		}
		young := one.VM{ID: 8, State: st, Created: now.Add(-10 * time.Minute)}
		if s := cfg.instanceStatus(young, false, now); s.ErrorInfo == nil {
			t.Errorf("state %d, 10m old: want error info", st)
		}
	}
}

func TestPlaceholderMessageStaysValidUTF8(t *testing.T) {
	e := newEnv(t)
	cause := errors.New(strings.Repeat("a", 199) + "é and more")
	e.s.mu.Lock()
	e.s.addPlaceholderLocked(errClassOther, "x", cause)
	e.s.addPlaceholderLocked(errClassOther, "x", errors.New("short \xff bad"))
	msg, short := e.s.failed[0].msg, e.s.failed[1].msg
	e.s.mu.Unlock()
	if !utf8.ValidString(msg) || !utf8.ValidString(short) {
		t.Fatalf("message is not valid UTF-8: %q, %q", msg, short)
	}
	resp := &pb.NodeGroupNodesResponse{Instances: []*pb.Instance{{
		Id: "x", Status: failedStatus(errClassOther, "x", msg),
	}}}
	if _, err := proto.Marshal(resp); err != nil {
		t.Fatalf("marshal: %v", err)
	}
}

func TestPlaceholderIDsDoNotRestartAtOne(t *testing.T) {
	e := newEnv(t)
	e.s.mu.Lock()
	e.s.addPlaceholderLocked(errClassOther, "x", errors.New("boom"))
	id := e.s.failed[0].id
	e.s.mu.Unlock()
	if id == placeholderPrefix+"1" || !isPlaceholderID(id) {
		t.Fatalf("placeholder id %q: want a clock-seeded, valid id", id)
	}
}

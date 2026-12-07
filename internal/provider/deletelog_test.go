package provider

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"github.com/alekc/one-autoscaler-provider/internal/one"
)

// captureHandler records every log record it is given.
type captureHandler struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.recs = append(h.recs, r)
	return nil
}
func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }

// find returns the attributes of every INFO record with the given message.
func (h *captureHandler) find(msg string) []map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []map[string]any
	for _, r := range h.recs {
		if r.Level != slog.LevelInfo || r.Message != msg {
			continue
		}
		attrs := map[string]any{}
		r.Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value.Any(); return true })
		out = append(out, attrs)
	}
	return out
}

func TestDeleteNodesLogsEachTerminateSent(t *testing.T) {
	e := newEnv(t)
	h := &captureHandler{}
	e.s.log = slog.New(h)
	name := testPrefix + "aaa111"
	member := e.f.Add(testUID, name, one.StateActive, one.LCMRunning)
	dying := e.f.Add(testUID, testPrefix+"bbb222", one.StateActive, one.LCMEpilog)
	e.refresh()

	err := e.deleteNodes(node(instanceID(member), ""), node(instanceID(dying), ""),
		node(instanceID(31337), ""), node(placeholderPrefix+"7", ""))
	if err != nil {
		t.Fatal(err)
	}
	// A repeat finds the VM already marked: no second line.
	if err := e.deleteNodes(node(instanceID(member), "")); err != nil {
		t.Fatal(err)
	}
	got := h.find("vm terminate sent")
	if len(got) != 1 {
		t.Fatalf("want one terminate line, got %d: %v", len(got), got)
	}
	if got[0]["id"] != int64(member) || got[0]["name"] != name {
		t.Fatalf("line carries %v, want id=%d name=%s", got[0], member, name)
	}
}

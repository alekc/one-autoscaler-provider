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
	nameA, nameB := testPrefix+"aaa111", testPrefix+"bbb222"
	a := e.f.Add(testUID, nameA, one.StateActive, one.LCMRunning)
	b := e.f.Add(testUID, nameB, one.StateActive, one.LCMRunning)
	dying := e.f.Add(testUID, testPrefix+"ccc333", one.StateActive, one.LCMEpilog)
	e.refresh()

	err := e.deleteNodes(node(instanceID(a), ""), node(instanceID(b), ""),
		node(instanceID(dying), ""), node(instanceID(31337), ""),
		node(placeholderPrefix+"7", ""))
	if err != nil {
		t.Fatal(err)
	}
	// A repeat finds the VMs already marked: no more lines.
	if err := e.deleteNodes(node(instanceID(a), ""), node(instanceID(b), "")); err != nil {
		t.Fatal(err)
	}
	got := h.find("vm terminate sent")
	if len(got) != 2 {
		t.Fatalf("want two terminate lines, got %d: %v", len(got), got)
	}
	want := map[int64]string{int64(a): nameA, int64(b): nameB}
	for _, l := range got {
		id, _ := l["id"].(int64)
		if name, ok := want[id]; !ok || l["name"] != name {
			t.Fatalf("unexpected line %v, want one of %v", l, want)
		}
		delete(want, id)
	}
	if len(want) != 0 {
		t.Fatalf("no line for %v", want)
	}
}
